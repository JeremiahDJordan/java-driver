/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.datastax.oss.driver.internal.core.trie;

import com.datastax.oss.driver.api.core.cql.BatchStatement;
import com.datastax.oss.driver.api.core.cql.BatchType;
import com.datastax.oss.driver.api.core.cql.BatchableStatement;
import com.datastax.oss.driver.api.core.cql.BoundStatement;
import com.datastax.oss.driver.api.core.cql.PreparedStatement;
import com.datastax.oss.driver.api.core.cql.Statement;
import com.datastax.oss.driver.internal.core.cql.DefaultPreparedStatement;
import com.datastax.oss.protocol.internal.ProtocolConstants;
import com.datastax.oss.protocol.internal.util.Bytes;
import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;

/**
 * Encodes eligible prepared {@link BoundStatement} and {@link BatchStatement} writes into {@link
 * TrieMutation} messages carrying Cassandra-exact {@code TriePartitionUpdateSerializer} payloads.
 * Returns {@code null} for any statement that should fall back to standard {@code EXECUTE}/{@code
 * BATCH}.
 */
public final class TrieMutationEncoder {

  private static final int IS_EMPTY_FLAG = 0x01;

  private static final int TYPE_LIVENESS = 4;
  private static final int TYPE_COMPLEX_MARKER = 5;
  private static final int TYPE_PARTITION_MARKER = 6;
  private static final int TYPE_TRIE_TOMBSTONE_MARKER = 7;
  private static final int TYPE_EMPTY_LIVENESS = 8;
  private static final int TYPE_CELL = 9;

  private static final int CELL_IS_DELETED = 0x01;
  private static final int CELL_IS_EXPIRING = 0x02;

  private static final int KIND_PARTITION = 0;
  private static final int KIND_ROW = 2;
  private static final int KIND_COLUMN = 3;

  private static final int MAX_TTL = 20 * 365 * 24 * 60 * 60;

  private TrieMutationEncoder() {}

  /**
   * Attempts to encode {@code statement} into a {@link TrieMutation}. Returns {@code null} if the
   * statement is ineligible (missing template, serial consistency, unsupported bind values,
   * duplicate {@code (tableId, pk)} in a batch, etc.), allowing caller to fall back cleanly.
   */
  public static TrieMutation tryEncode(
      Statement<?> statement,
      int consistencyCode,
      int serialConsistencyCode,
      long queryTimestamp,
      int nowInSeconds) {
    if (serialConsistencyCode != ProtocolConstants.ConsistencyLevel.SERIAL
        && serialConsistencyCode != ProtocolConstants.ConsistencyLevel.LOCAL_SERIAL) {
      // ok (not LWT)
    } else if (statement instanceof BoundStatement || statement instanceof BatchStatement) {
      // Java driver defaults serialConsistencyCode to SERIAL even for non-LWT writes; only reject
      // if explicitly set on the statement itself!
      if (statement.getSerialConsistencyLevel() != null) {
        return null;
      }
    }

    boolean hasClientTs = queryTimestamp != Statement.NO_DEFAULT_TIMESTAMP;
    boolean hasNowInSec = nowInSeconds != Statement.NO_NOW_IN_SECONDS;

    if (statement instanceof BoundStatement) {
      BoundStatement bs = (BoundStatement) statement;
      EncodedBound encoded =
          tryEncodeBound(
              bs,
              hasClientTs ? queryTimestamp : 0L,
              hasNowInSec ? nowInSeconds : 0L,
              hasClientTs,
              hasNowInSec);
      if (encoded == null) {
        return null;
      }
      int flags =
          (encoded.usesClientTs ? TrieMutation.FLAG_HAS_CLIENT_TIMESTAMP : 0)
              | (hasNowInSec ? TrieMutation.FLAG_HAS_NOW_IN_SEC : 0);
      return new TrieMutation(
          consistencyCode,
          flags,
          encoded.effectiveTs,
          hasNowInSec ? nowInSeconds : -1L,
          0,
          Collections.singletonList(encoded.entry));
    }

    if (statement instanceof BatchStatement) {
      BatchStatement batch = (BatchStatement) statement;
      if (batch.size() == 0 || batch.getBatchType() == BatchType.COUNTER) {
        return null;
      }
      List<TrieMutation.Entry> entries = new ArrayList<>(batch.size());
      Set<TablePkKey> seen = new HashSet<>(batch.size() * 2);
      long batchTs = hasClientTs ? queryTimestamp : 0L;
      for (BatchableStatement<?> child : batch) {
        if (!(child instanceof BoundStatement)) {
          return null;
        }
        BoundStatement bs = (BoundStatement) child;
        TrieWriteTemplate tpl = getTemplate(bs.getPreparedStatement());
        if (tpl == null || tpl.timestampBindIndex >= 0) {
          // Mixed/per-statement USING TIMESTAMP in batches falls back to standard BATCH.
          return null;
        }
        EncodedBound enc =
            tryEncodeBound(bs, batchTs, hasNowInSec ? nowInSeconds : 0L, hasClientTs, hasNowInSec);
        if (enc == null) {
          return null;
        }
        if (!seen.add(new TablePkKey(enc.entry.tableId, enc.rawPk))) {
          return null; // Duplicate (tableId, pk) falls back to standard BATCH.
        }
        entries.add(enc.entry);
      }
      int flags =
          (hasClientTs ? TrieMutation.FLAG_HAS_CLIENT_TIMESTAMP : 0)
              | (hasNowInSec ? TrieMutation.FLAG_HAS_NOW_IN_SEC : 0)
              | (batch.getBatchType() == BatchType.LOGGED ? TrieMutation.FLAG_LOGGED_BATCH : 0);
      return new TrieMutation(
          consistencyCode,
          flags,
          hasClientTs ? batchTs : Long.MIN_VALUE,
          hasNowInSec ? nowInSeconds : -1L,
          0,
          entries);
    }

    return null;
  }

  private static TrieWriteTemplate getTemplate(PreparedStatement ps) {
    if (ps instanceof DefaultPreparedStatement) {
      return ((DefaultPreparedStatement) ps).getTrieWriteTemplate();
    }
    return null;
  }

  private static final class EncodedBound {
    final TrieMutation.Entry entry;
    final byte[] rawPk;
    final boolean usesClientTs;
    final long effectiveTs;

    EncodedBound(TrieMutation.Entry entry, byte[] rawPk, boolean usesClientTs, long effectiveTs) {
      this.entry = entry;
      this.rawPk = rawPk;
      this.usesClientTs = usesClientTs;
      this.effectiveTs = effectiveTs;
    }
  }

  private static EncodedBound tryEncodeBound(
      BoundStatement bs,
      long defaultTs,
      long defaultNowInSec,
      boolean hasDefaultTs,
      boolean hasNowInSec) {
    PreparedStatement ps = bs.getPreparedStatement();
    TrieWriteTemplate tpl = getTemplate(ps);
    if (tpl == null) {
      return null;
    }

    List<ByteBuffer> values = bs.getValues();

    // Resolve timestamp (explicit USING TIMESTAMP ? overrides defaultTimestamp).
    // When no client timestamp is supplied, use current wall-clock micros as the delta base so
    // EncodingStats.minTimestamp matches the current epoch width.
    boolean usesClientTs = hasDefaultTs;
    long ts =
        hasDefaultTs
            ? defaultTs
            : Math.max(VIntCoding.TIMESTAMP_EPOCH + 1L, System.currentTimeMillis() * 1000L);
    if (tpl.timestampBindIndex >= 0) {
      if (!bs.isSet(tpl.timestampBindIndex)) {
        return null;
      }
      ByteBuffer tsBuf = values.get(tpl.timestampBindIndex);
      if (tsBuf == null || tsBuf.remaining() != 8) {
        return null;
      }
      ts = tsBuf.getLong(tsBuf.position());
      usesClientTs = true;
    }

    // Resolve TTL: explicit null or empty disables TTL (0); UNSET inherits table defaultTtl.
    int ttl = tpl.defaultTtl;
    if (tpl.ttlBindIndex >= 0 && bs.isSet(tpl.ttlBindIndex)) {
      ByteBuffer ttlBuf = values.get(tpl.ttlBindIndex);
      if (ttlBuf == null || !ttlBuf.hasRemaining()) {
        ttl = 0;
      } else if (ttlBuf.remaining() == 4) {
        ttl = ttlBuf.getInt(ttlBuf.position());
        if (ttl < 0 || ttl > MAX_TTL) {
          return null;
        }
      } else {
        return null;
      }
    }

    // Extract partition key components.
    List<ByteBuffer> pkComps = new ArrayList<>(tpl.pkBindIndexes.length);
    for (int idx : tpl.pkBindIndexes) {
      if (!bs.isSet(idx)) {
        return null;
      }
      ByteBuffer val = values.get(idx);
      if (val == null) {
        return null;
      }
      pkComps.add(val);
    }
    byte[] rawPk = ByteComparableCodec.packPartitionKey(pkComps);
    if (rawPk == null || rawPk.length == 0) {
      return null;
    }

    // Extract clustering key components (if present in template).
    byte[] ckOss50 = null;
    if (tpl.ckBindIndexes.length > 0) {
      if (tpl.ckBindIndexes.length != tpl.ckComponents.size()) {
        return null;
      }
      List<ByteBuffer> ckVals = new ArrayList<>(tpl.ckBindIndexes.length);
      for (int idx : tpl.ckBindIndexes) {
        if (!bs.isSet(idx)) {
          return null;
        }
        ByteBuffer val = values.get(idx);
        if (val == null) {
          return null;
        }
        ckVals.add(val);
      }
      ckOss50 = ByteComparableCodec.encodeClustering(tpl.ckComponents, ckVals);
      if (ckOss50.length > 65535) {
        return null;
      }
    } else if (tpl.ckComponents.isEmpty()) {
      ckOss50 = ByteComparableCodec.encodeClustering(tpl.ckComponents, Collections.emptyList());
    }

    // Build live and deletion trie entries with canonical EncodingStats.
    List<OnDiskTrieImmediateWriter.Entry> liveEntries = new ArrayList<>();
    List<OnDiskTrieImmediateWriter.Entry> delEntries = new ArrayList<>();

    // Always include PARTITION_MARKER at root.
    liveEntries.add(
        new OnDiskTrieImmediateWriter.Entry(new byte[0], new byte[] {TYPE_PARTITION_MARKER}));

    List<TrieWriteTemplate.ColumnBinding> usedStatics = new ArrayList<>();
    List<TrieWriteTemplate.ColumnBinding> usedRegulars = new ArrayList<>();
    boolean hasComplexOverwrite = false;

    // Pre-scan bindings (and decode/cache non-null complex values) so EncodingStats exactly
    // matches emitted cells and malformed complex buffers fall back before emitting deletions.
    @SuppressWarnings("unchecked")
    List<ComplexElem>[] decodedComplex = new List[tpl.columnBindings.size()];
    boolean anyDeletion = tpl.isPartitionLevelDelete() || tpl.isPointRowDelete();
    boolean anyExpiring = false;
    if (tpl.statementKind == TrieWriteTemplate.KIND_INSERT && ttl > 0 && ckOss50 != null) {
      anyExpiring = true;
    }
    for (int i = 0; i < tpl.columnBindings.size(); i++) {
      TrieWriteTemplate.ColumnBinding cb = tpl.columnBindings.get(i);
      if (cb.isDeletion) {
        anyDeletion = true;
        continue;
      }
      if (!bs.isSet(cb.bindIndex)) {
        continue;
      }
      ByteBuffer val = values.get(cb.bindIndex);
      if (cb.isComplex()) {
        // Full complex overwrite (including null assignment) writes a COLUMN deletion at ts - 1.
        hasComplexOverwrite = true;
        anyDeletion = true;
        if (val != null) {
          List<ComplexElem> elems = decodeComplexValue(cb, val);
          if (elems == null) {
            return null;
          }
          decodedComplex[i] = elems;
          if (!elems.isEmpty() && ttl > 0) {
            anyExpiring = true;
          }
        }
      } else if (val == null) {
        anyDeletion = true;
      } else if (ttl > 0) {
        anyExpiring = true;
      }
    }

    if (ts == Long.MIN_VALUE) {
      return null;
    }
    long maxAllowedLdt = Integer.MAX_VALUE - 1L;
    long nowBase;
    if (hasNowInSec) {
      nowBase = defaultNowInSec;
    } else {
      long maxPlaceholderBase = anyExpiring ? (maxAllowedLdt - ttl) : maxAllowedLdt;
      long approxNowSec = System.currentTimeMillis() / 1000L;
      nowBase =
          Math.max(VIntCoding.DELETION_TIME_EPOCH + 1L, Math.min(approxNowSec, maxPlaceholderBase));
    }
    long minTs = hasComplexOverwrite ? (ts - 1L) : ts;
    long minLdt =
        anyDeletion ? nowBase : (anyExpiring ? (nowBase + ttl) : VIntCoding.DELETION_TIME_EPOCH);
    long maxLdt = anyExpiring ? (nowBase + ttl) : minLdt;
    if (minTs < VIntCoding.TIMESTAMP_EPOCH
        || (ts - minTs) < 0
        || minLdt < VIntCoding.DELETION_TIME_EPOCH
        || minLdt > maxAllowedLdt
        || maxLdt > maxAllowedLdt
        || (maxLdt - minLdt) > Integer.MAX_VALUE) {
      return null;
    }
    int minTtl = anyExpiring ? ttl : 0;
    VIntCoding.EncodingStats stats = new VIntCoding.EncodingStats(minTs, minLdt, minTtl);

    int rowCountIncludingStatic = 0;
    int tombstoneCount = 0;
    long dataSize = 0L;
    boolean hasContent = false;

    if (tpl.isPartitionLevelDelete()) {
      byte[] openMarker =
          encodeBoundaryMarker(stats, false, 0, 0, 0, true, ts, nowBase, KIND_PARTITION, false);
      byte[] closeMarker =
          encodeBoundaryMarker(stats, true, ts, nowBase, KIND_PARTITION, false, 0, 0, 0, false);
      delEntries.add(new OnDiskTrieImmediateWriter.Entry(new byte[0], openMarker, closeMarker));
      tombstoneCount++;
      dataSize += 12;
      hasContent = true;
    } else if (tpl.isPointRowDelete()) {
      byte[] openMarker =
          encodeBoundaryMarker(stats, false, 0, 0, 0, true, ts, nowBase, KIND_ROW, true);
      byte[] closeMarker =
          encodeBoundaryMarker(stats, true, ts, nowBase, KIND_ROW, false, 0, 0, 0, true);
      delEntries.add(new OnDiskTrieImmediateWriter.Entry(ckOss50, openMarker, closeMarker));
      tombstoneCount++;
      dataSize += 12;
      hasContent = true;
    } else {
      boolean wroteStaticRow = false;
      boolean wroteRegularRow = false;
      boolean wroteStaticRowDelMarker = false;
      boolean wroteRegularRowDelMarker = false;

      if (tpl.statementKind == TrieWriteTemplate.KIND_INSERT && ckOss50 != null) {
        liveEntries.add(
            new OnDiskTrieImmediateWriter.Entry(
                ckOss50, encodeLiveness(stats, ts, ttl, ttl > 0 ? nowBase + ttl : 0L)));
        wroteRegularRow = true;
        hasContent = true;
        dataSize += ttl > 0 ? 20 : 8;
      }

      for (int i = 0; i < tpl.columnBindings.size(); i++) {
        TrieWriteTemplate.ColumnBinding cb = tpl.columnBindings.get(i);
        byte[] rowPrefix = cb.isStatic ? new byte[] {(byte) ByteComparableCodec.EXCLUDED} : ckOss50;
        if (rowPrefix == null) {
          return null;
        }
        byte[] colKey = ByteComparableCodec.encodeUnsignedVarInt(cb.trieColId);
        byte[] colPath = concat(rowPrefix, colKey);

        if (cb.isDeletion) {
          if (cb.isStatic) {
            usedStatics.add(cb);
          } else {
            usedRegulars.add(cb);
          }
          if (cb.isComplex()) {
            if (cb.isStatic && !wroteStaticRowDelMarker) {
              byte[] rowMarker = encodeBoundaryMarker(stats, false, 0, 0, 0, false, 0, 0, 0, true);
              delEntries.add(new OnDiskTrieImmediateWriter.Entry(rowPrefix, rowMarker, rowMarker));
              wroteStaticRowDelMarker = true;
            } else if (!cb.isStatic && !wroteRegularRowDelMarker) {
              byte[] rowMarker = encodeBoundaryMarker(stats, false, 0, 0, 0, false, 0, 0, 0, true);
              delEntries.add(new OnDiskTrieImmediateWriter.Entry(rowPrefix, rowMarker, rowMarker));
              wroteRegularRowDelMarker = true;
            }
            byte[] open =
                encodeBoundaryMarker(stats, false, 0, 0, 0, true, ts, nowBase, KIND_COLUMN, false);
            byte[] close =
                encodeBoundaryMarker(stats, true, ts, nowBase, KIND_COLUMN, false, 0, 0, 0, false);
            delEntries.add(new OnDiskTrieImmediateWriter.Entry(colPath, open, close));
            tombstoneCount++;
            dataSize += 12;
            hasContent = true;
          } else {
            if (cb.isStatic && !wroteStaticRow) {
              liveEntries.add(
                  new OnDiskTrieImmediateWriter.Entry(rowPrefix, new byte[] {TYPE_EMPTY_LIVENESS}));
              wroteStaticRow = true;
            } else if (!cb.isStatic && !wroteRegularRow) {
              liveEntries.add(
                  new OnDiskTrieImmediateWriter.Entry(rowPrefix, new byte[] {TYPE_EMPTY_LIVENESS}));
              wroteRegularRow = true;
            }
            liveEntries.add(
                new OnDiskTrieImmediateWriter.Entry(
                    colPath, encodeTombstoneCell(stats, ts, nowBase)));
            tombstoneCount++;
            dataSize += 20;
            hasContent = true;
          }
          continue;
        }

        if (!bs.isSet(cb.bindIndex)) {
          continue; // UNSET -> omit column
        }
        ByteBuffer val = values.get(cb.bindIndex);
        if (cb.isStatic) {
          usedStatics.add(cb);
        } else {
          usedRegulars.add(cb);
        }

        if (cb.isComplex()) {
          if (cb.isStatic && !wroteStaticRowDelMarker) {
            byte[] rowMarker = encodeBoundaryMarker(stats, false, 0, 0, 0, false, 0, 0, 0, true);
            delEntries.add(new OnDiskTrieImmediateWriter.Entry(rowPrefix, rowMarker, rowMarker));
            wroteStaticRowDelMarker = true;
          } else if (!cb.isStatic && !wroteRegularRowDelMarker) {
            byte[] rowMarker = encodeBoundaryMarker(stats, false, 0, 0, 0, false, 0, 0, 0, true);
            delEntries.add(new OnDiskTrieImmediateWriter.Entry(rowPrefix, rowMarker, rowMarker));
            wroteRegularRowDelMarker = true;
          }
          long delTs = ts - 1L;
          byte[] open =
              encodeBoundaryMarker(stats, false, 0, 0, 0, true, delTs, nowBase, KIND_COLUMN, false);
          byte[] close =
              encodeBoundaryMarker(stats, true, delTs, nowBase, KIND_COLUMN, false, 0, 0, 0, false);
          delEntries.add(new OnDiskTrieImmediateWriter.Entry(colPath, open, close));
          dataSize += 12;
          hasContent = true;

          List<ComplexElem> elems = decodedComplex[i];
          if (elems != null && !elems.isEmpty()) {
            if (cb.isStatic && !wroteStaticRow) {
              liveEntries.add(
                  new OnDiskTrieImmediateWriter.Entry(rowPrefix, new byte[] {TYPE_EMPTY_LIVENESS}));
              wroteStaticRow = true;
            } else if (!cb.isStatic && !wroteRegularRow) {
              liveEntries.add(
                  new OnDiskTrieImmediateWriter.Entry(rowPrefix, new byte[] {TYPE_EMPTY_LIVENESS}));
              wroteRegularRow = true;
            }
            liveEntries.add(
                new OnDiskTrieImmediateWriter.Entry(colPath, new byte[] {TYPE_COMPLEX_MARKER}));
            for (int eIdx = 0; eIdx < elems.size(); eIdx++) {
              ComplexElem ce = elems.get(eIdx);
              byte[] cellPathOss50 =
                  ByteComparableCodec.encodeCellPath(cb.cellPathType, ce.pathKey);
              byte[] fullCellPath = concat(colPath, cellPathOss50);
              if (fullCellPath.length > 65535 + 1024) {
                return null;
              }
              byte[] payload =
                  encodeLiveCell(stats, ts, ttl, ttl > 0 ? nowBase + ttl : 0L, ce.value);
              liveEntries.add(new OnDiskTrieImmediateWriter.Entry(fullCellPath, payload));
              dataSize += 20 + ce.value.remaining();
            }
          }
        } else {
          if (cb.isStatic && !wroteStaticRow) {
            liveEntries.add(
                new OnDiskTrieImmediateWriter.Entry(rowPrefix, new byte[] {TYPE_EMPTY_LIVENESS}));
            wroteStaticRow = true;
          } else if (!cb.isStatic && !wroteRegularRow) {
            liveEntries.add(
                new OnDiskTrieImmediateWriter.Entry(rowPrefix, new byte[] {TYPE_EMPTY_LIVENESS}));
            wroteRegularRow = true;
          }
          if (val == null) {
            liveEntries.add(
                new OnDiskTrieImmediateWriter.Entry(
                    colPath, encodeTombstoneCell(stats, ts, nowBase)));
            tombstoneCount++;
            dataSize += 20;
          } else {
            byte[] payload = encodeLiveCell(stats, ts, ttl, ttl > 0 ? nowBase + ttl : 0L, val);
            liveEntries.add(new OnDiskTrieImmediateWriter.Entry(colPath, payload));
            dataSize += 20 + val.remaining();
          }
          hasContent = true;
        }
      }

      if (wroteStaticRow) {
        rowCountIncludingStatic++;
      }
      if (wroteRegularRow) {
        rowCountIncludingStatic++;
      }
    }

    if (!hasContent) {
      return null;
    }

    // Sort used static/regular columns by trieColId ascending (matching Columns order).
    usedStatics.sort(Comparator.comparingInt(c -> c.trieColId));
    usedRegulars.sort(Comparator.comparingInt(c -> c.trieColId));

    byte[] trieBytes = OnDiskTrieImmediateWriter.writeDeletionAware(liveEntries, delEntries);

    // Assemble the TriePartitionUpdateSerializer wire envelope.
    ByteArrayOutputStream out = new ByteArrayOutputStream(64 + rawPk.length + trieBytes.length);
    VIntCoding.writeUnsignedVInt32(rawPk.length, out);
    out.write(rawPk, 0, rawPk.length);
    out.write(hasContent ? 0 : IS_EMPTY_FLAG);
    VIntCoding.writeUnsignedVInt32(rowCountIncludingStatic, out);
    VIntCoding.writeUnsignedVInt32(tombstoneCount, out);
    VIntCoding.writeUnsignedVInt32((int) Math.min(Integer.MAX_VALUE, dataSize), out);

    // SerializationHeader.serializer.serializeForMessaging(header, null, out, true)
    VIntCoding.writeUnsignedVInt(stats.minTimestamp - VIntCoding.TIMESTAMP_EPOCH, out);
    VIntCoding.writeUnsignedVInt32(
        (int) (stats.minLocalDeletionTime - VIntCoding.DELETION_TIME_EPOCH), out);
    VIntCoding.writeUnsignedVInt32(stats.minTtl - VIntCoding.TTL_EPOCH, out);
    writeColumns(usedStatics, out);
    writeColumns(usedRegulars, out);

    // Column indexes (statics then regulars)
    for (TrieWriteTemplate.ColumnBinding cb : usedStatics) {
      VIntCoding.writeUnsignedVInt32(cb.trieColId, out);
    }
    for (TrieWriteTemplate.ColumnBinding cb : usedRegulars) {
      VIntCoding.writeUnsignedVInt32(cb.trieColId, out);
    }

    // Length-prefixed trieBytes
    VIntCoding.writeUnsignedVInt32(trieBytes.length, out);
    out.write(trieBytes, 0, trieBytes.length);

    TrieMutation.Entry entry =
        new TrieMutation.Entry(
            Bytes.getArray(ps.getId()),
            tpl.templateSchemaFingerprint,
            tpl.tableId,
            out.toByteArray());
    return new EncodedBound(entry, rawPk, usesClientTs, usesClientTs ? ts : Long.MIN_VALUE);
  }

  private static void writeColumns(
      List<TrieWriteTemplate.ColumnBinding> cols, ByteArrayOutputStream out) {
    VIntCoding.writeUnsignedVInt(cols.size(), out);
    for (int i = 0; i < cols.size(); i++) {
      byte[] nameBytes = cols.get(i).columnName.getBytes(StandardCharsets.UTF_8);
      VIntCoding.writeUnsignedVInt32(nameBytes.length, out);
      out.write(nameBytes, 0, nameBytes.length);
    }
  }

  private static byte[] encodeLiveness(
      VIntCoding.EncodingStats stats, long ts, int ttl, long localExp) {
    ByteArrayOutputStream out = new ByteArrayOutputStream(16);
    out.write(TYPE_LIVENESS);
    boolean expiring = ttl > 0;
    out.write(expiring ? 1 : 0);
    VIntCoding.writeUnsignedVInt(ts - stats.minTimestamp, out);
    if (expiring) {
      VIntCoding.writeUnsignedVInt32(ttl - stats.minTtl, out);
      VIntCoding.writeUnsignedVInt32((int) (localExp - stats.minLocalDeletionTime), out);
    }
    return out.toByteArray();
  }

  private static byte[] encodeLiveCell(
      VIntCoding.EncodingStats stats, long ts, int ttl, long localExp, ByteBuffer value) {
    int valLen = value == null ? 0 : value.remaining();
    ByteArrayOutputStream out = new ByteArrayOutputStream(16 + valLen);
    out.write(TYPE_CELL);
    boolean expiring = ttl > 0;
    out.write(expiring ? CELL_IS_EXPIRING : 0);
    VIntCoding.writeUnsignedVInt(ts - stats.minTimestamp, out);
    if (expiring) {
      VIntCoding.writeUnsignedVInt32((int) (localExp - stats.minLocalDeletionTime), out);
      VIntCoding.writeUnsignedVInt32(ttl - stats.minTtl, out);
    }
    if (valLen > 0) {
      ByteBuffer dup = value.duplicate();
      for (int i = 0; i < valLen; i++) {
        out.write(dup.get() & 0xFF);
      }
    }
    return out.toByteArray();
  }

  private static byte[] encodeTombstoneCell(
      VIntCoding.EncodingStats stats, long ts, long localDelTime) {
    ByteArrayOutputStream out = new ByteArrayOutputStream(16);
    out.write(TYPE_CELL);
    out.write(CELL_IS_DELETED);
    VIntCoding.writeUnsignedVInt(ts - stats.minTimestamp, out);
    VIntCoding.writeUnsignedVInt32((int) (localDelTime - stats.minLocalDeletionTime), out);
    return out.toByteArray();
  }

  private static byte[] encodeBoundaryMarker(
      VIntCoding.EncodingStats stats,
      boolean hasLeft,
      long leftTs,
      long leftLdt,
      int leftKind,
      boolean hasRight,
      long rightTs,
      long rightLdt,
      int rightKind,
      boolean hasRowLevelMarker) {
    ByteArrayOutputStream out = new ByteArrayOutputStream(24);
    out.write(TYPE_TRIE_TOMBSTONE_MARKER);
    writeCovering(out, stats, hasLeft, leftTs, leftLdt, leftKind);
    writeCovering(out, stats, hasRight, rightTs, rightLdt, rightKind);
    out.write(0); // no point deletion
    out.write(hasRowLevelMarker ? 1 : 0);
    return out.toByteArray();
  }

  private static void writeCovering(
      ByteArrayOutputStream out,
      VIntCoding.EncodingStats stats,
      boolean present,
      long ts,
      long ldt,
      int kind) {
    if (!present) {
      out.write(0);
      return;
    }
    out.write(1);
    // SerializationHeader.writeDeletionTime writes timestamp FIRST, then localDeletionTime!
    VIntCoding.writeUnsignedVInt(ts - stats.minTimestamp, out);
    VIntCoding.writeUnsignedVInt32((int) (ldt - stats.minLocalDeletionTime), out);
    out.write(kind);
  }

  private static final class ComplexElem {
    final ByteBuffer pathKey;
    final ByteBuffer value;

    ComplexElem(ByteBuffer pathKey, ByteBuffer value) {
      this.pathKey = pathKey;
      this.value = value;
    }
  }

  private static List<ComplexElem> decodeComplexValue(
      TrieWriteTemplate.ColumnBinding cb, ByteBuffer val) {
    ByteBuffer dup = val.duplicate();
    if (cb.complexKind == TrieLayoutDescriptor.COMPLEX_MAP) {
      if (dup.remaining() < 4) return null;
      int count = dup.getInt();
      if (count < 0 || count * 8L > dup.remaining()) return null;
      List<ComplexElem> out = new ArrayList<>(Math.min(count, 64));
      for (int i = 0; i < count; i++) {
        if (dup.remaining() < 4) return null;
        int kLen = dup.getInt();
        if (kLen < 0 || kLen > dup.remaining()) return null;
        ByteBuffer k = sliceAndAdvance(dup, kLen);
        if (dup.remaining() < 4) return null;
        int vLen = dup.getInt();
        if (vLen < 0 || vLen > dup.remaining()) return null;
        ByteBuffer v = sliceAndAdvance(dup, vLen);
        out.add(new ComplexElem(k, v));
      }
      return dup.hasRemaining() ? null : out;
    }
    if (cb.complexKind == TrieLayoutDescriptor.COMPLEX_SET) {
      if (dup.remaining() < 4) return null;
      int count = dup.getInt();
      if (count < 0 || count * 4L > dup.remaining()) return null;
      List<ComplexElem> out = new ArrayList<>(Math.min(count, 64));
      ByteBuffer empty = ByteBuffer.allocate(0);
      for (int i = 0; i < count; i++) {
        if (dup.remaining() < 4) return null;
        int eLen = dup.getInt();
        if (eLen < 0 || eLen > dup.remaining()) return null;
        ByteBuffer e = sliceAndAdvance(dup, eLen);
        out.add(new ComplexElem(e, empty));
      }
      return dup.hasRemaining() ? null : out;
    }
    if (cb.complexKind == TrieLayoutDescriptor.COMPLEX_UDT) {
      List<ComplexElem> out = new ArrayList<>();
      int idx = 0;
      while (dup.hasRemaining()) {
        if (dup.remaining() < 4 || idx > Short.MAX_VALUE) return null;
        int fLen = dup.getInt();
        if (fLen >= 0) {
          if (fLen > dup.remaining()) return null;
          ByteBuffer fVal = sliceAndAdvance(dup, fLen);
          ByteBuffer idxBuf = ByteBuffer.allocate(2);
          idxBuf.putShort(0, (short) idx);
          out.add(new ComplexElem(idxBuf, fVal));
        }
        idx++;
      }
      return out;
    }
    // Non-frozen LIST requires unique monotonic TimeUUID element keys; fall back to EXECUTE/BATCH.
    return null;
  }

  private static ByteBuffer sliceAndAdvance(ByteBuffer buf, int len) {
    ByteBuffer s = buf.slice();
    s.limit(len);
    buf.position(buf.position() + len);
    return s;
  }

  private static byte[] concat(byte[] a, byte[] b) {
    byte[] res = new byte[a.length + b.length];
    System.arraycopy(a, 0, res, 0, a.length);
    System.arraycopy(b, 0, res, a.length, b.length);
    return res;
  }

  private static final class TablePkKey {
    final UUID tableId;
    final byte[] pk;

    TablePkKey(UUID tableId, byte[] pk) {
      this.tableId = tableId;
      this.pk = pk;
    }

    @Override
    public boolean equals(Object o) {
      if (this == o) return true;
      if (!(o instanceof TablePkKey)) return false;
      TablePkKey that = (TablePkKey) o;
      return tableId.equals(that.tableId) && Arrays.equals(pk, that.pk);
    }

    @Override
    public int hashCode() {
      return 31 * Objects.hashCode(tableId) + Arrays.hashCode(pk);
    }
  }
}
