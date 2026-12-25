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

import com.datastax.oss.driver.api.core.cql.ColumnDefinition;
import com.datastax.oss.driver.api.core.cql.ColumnDefinitions;
import com.datastax.oss.driver.api.core.cql.Row;
import com.datastax.oss.driver.api.core.type.UserDefinedType;
import com.datastax.oss.driver.internal.core.context.InternalDriverContext;
import com.datastax.oss.driver.internal.core.cql.DefaultRow;
import com.datastax.oss.driver.internal.core.util.CountingIterator;
import com.datastax.oss.protocol.internal.Message;
import com.datastax.oss.protocol.internal.PrimitiveCodec;
import com.datastax.oss.protocol.internal.ProtocolConstants;
import com.datastax.oss.protocol.internal.response.Result;
import com.datastax.oss.protocol.internal.response.result.RawType;
import com.datastax.oss.protocol.internal.response.result.RowsMetadata;
import io.netty.buffer.ByteBuf;
import java.nio.ByteBuffer;
import java.util.AbstractList;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

/**
 * Native-protocol {@code RESULT} message of kind {@code TRIE_ROWS (0x40)}, carrying one or more
 * canonical live trie segments directly without coordinator row reserialization.
 *
 * <p>The {@link TrieLayoutDescriptor} follows the result metadata unless the metadata has {@code
 * NO_METADATA} set; {@link #layout} is then null and the caller supplies the layout cached for the
 * request's {@code result_metadata_id}.
 */
public final class TrieRows extends Result {

  public static final int KIND_TRIE_ROWS = 0x40;

  public static final byte SEGMENT_FLAG_SINGLE_PARTITION = 1 << 0;
  public static final byte SEGMENT_FLAG_REVERSED = 1 << 1;

  /** Only set if a static column is selected. The trie can have a static row without it. */
  public static final byte SEGMENT_FLAG_HAS_STATIC_ROW = 1 << 2;

  /**
   * The segment's rows are emitted in the order given by {@link Segment#rowOrder}, an index
   * permutation over the rows decoded in trie order. Only valid on a single-segment response.
   */
  public static final byte SEGMENT_FLAG_HAS_ROW_ORDER = 1 << 3;

  /**
   * The segment carries explicit {@code trieColId -> resultSlot} maps; without it, static and
   * regular trie column {@code j} feeds the {@code j}-th static or regular projection slot.
   */
  public static final byte SEGMENT_FLAG_HAS_COLUMN_REMAP = 1 << 4;

  private static final int KNOWN_SEGMENT_FLAGS = 0x1F;

  private static final int[] NO_IDS = new int[0];

  private static final int TYPE_COMPLEX_MARKER = 5;
  private static final int TYPE_PARTITION_MARKER = 6;
  private static final int TYPE_EMPTY_LIVENESS = 8;
  private static final int TYPE_PARTITION_DATA = 10;

  // The types that have flags in the bits below them.
  private static final int TYPE_LIVENESS = 0x20;
  private static final int TYPE_CELL = 0x40;
  private static final int FLAGS_MASK = 0x1F;

  /** A whole complex column, see {@link PackedCells}. The bits below it are part of its header. */
  private static final int TYPE_PACKED_CELLS = 0x80;

  private static final int FLAG_IS_DELETED = 0x01;
  private static final int FLAG_IS_EXPIRING = 0x02;

  /**
   * The timestamp delta follows, and those of the expiration time and the TTL if expiring. Without
   * this flag the value follows, whether the cell has the times of its row or of the segment.
   */
  private static final int FLAG_HAS_TIMES = 0x04;

  public static final class Segment {
    public final byte segmentFlags;
    public final int segmentRowCount;
    public final ByteBuffer singlePartitionKey;
    // Explicit column maps, empty without SEGMENT_FLAG_HAS_COLUMN_REMAP.
    public final int[] staticTrieColIds;
    public final int[] staticResultSlots;
    public final int[] regularTrieColIds;
    public final int[] regularResultSlots;
    public final byte[] liveTrieBytes;
    /** Emission order of the rows decoded in trie order, or null without {@code HAS_ROW_ORDER}. */
    public final int[] rowOrder;

    /** Builds a segment using identity column mapping. */
    public Segment(
        byte segmentFlags,
        int segmentRowCount,
        ByteBuffer singlePartitionKey,
        byte[] liveTrieBytes,
        int[] rowOrder) {
      this(
          segmentFlags,
          segmentRowCount,
          singlePartitionKey,
          NO_IDS,
          NO_IDS,
          NO_IDS,
          NO_IDS,
          liveTrieBytes,
          rowOrder);
    }

    public Segment(
        byte segmentFlags,
        int segmentRowCount,
        ByteBuffer singlePartitionKey,
        int[] staticTrieColIds,
        int[] staticResultSlots,
        int[] regularTrieColIds,
        int[] regularResultSlots,
        byte[] liveTrieBytes,
        int[] rowOrder) {
      if ((segmentFlags & ~KNOWN_SEGMENT_FLAGS) != 0) {
        throw new IllegalArgumentException(
            "Unknown TRIE_ROWS segment flags: 0x" + Integer.toHexString(segmentFlags & 0xFF));
      }
      if ((segmentFlags & SEGMENT_FLAG_HAS_ROW_ORDER) != 0) {
        if (rowOrder == null) {
          throw new IllegalArgumentException("Missing rowOrder for HAS_ROW_ORDER segment");
        }
        validateRowOrder(rowOrder, segmentRowCount);
      } else if (rowOrder != null) {
        throw new IllegalArgumentException("rowOrder given without HAS_ROW_ORDER flag");
      }
      if (staticTrieColIds.length != staticResultSlots.length
          || regularTrieColIds.length != regularResultSlots.length) {
        throw new IllegalArgumentException("Mismatched TRIE_ROWS column map lengths");
      }
      if ((segmentFlags & SEGMENT_FLAG_HAS_COLUMN_REMAP) == 0
          && (staticTrieColIds.length > 0 || regularTrieColIds.length > 0)) {
        throw new IllegalArgumentException("Column maps given without HAS_COLUMN_REMAP flag");
      }
      this.segmentFlags = segmentFlags;
      this.segmentRowCount = segmentRowCount;
      this.singlePartitionKey = singlePartitionKey;
      this.staticTrieColIds = staticTrieColIds;
      this.staticResultSlots = staticResultSlots;
      this.regularTrieColIds = regularTrieColIds;
      this.regularResultSlots = regularResultSlots;
      this.liveTrieBytes = liveTrieBytes;
      this.rowOrder = rowOrder;
    }

    public boolean isSinglePartition() {
      return (segmentFlags & SEGMENT_FLAG_SINGLE_PARTITION) != 0;
    }

    public boolean isReversed() {
      return (segmentFlags & SEGMENT_FLAG_REVERSED) != 0;
    }

    public boolean hasRowOrder() {
      return (segmentFlags & SEGMENT_FLAG_HAS_ROW_ORDER) != 0;
    }

    public boolean hasColumnRemap() {
      return (segmentFlags & SEGMENT_FLAG_HAS_COLUMN_REMAP) != 0;
    }

    private static void validateRowOrder(int[] rowOrder, int segmentRowCount) {
      if (rowOrder.length != segmentRowCount) {
        throw new IllegalArgumentException(
            "rowOrder length " + rowOrder.length + " != segmentRowCount " + segmentRowCount);
      }
      boolean[] seen = new boolean[segmentRowCount];
      for (int i = 0; i < rowOrder.length; i++) {
        int idx = rowOrder[i];
        if (idx < 0 || idx >= segmentRowCount) {
          throw new IllegalArgumentException(
              "Out-of-range rowOrder index " + idx + " for segmentRowCount " + segmentRowCount);
        }
        if (seen[idx]) {
          throw new IllegalArgumentException("Duplicate rowOrder index " + idx);
        }
        seen[idx] = true;
      }
    }
  }

  public final RowsMetadata metadata;
  /** Null iff {@link #metadata} has {@code NO_METADATA} set. */
  public final TrieLayoutDescriptor layout;

  public final List<Segment> segments;

  public TrieRows(RowsMetadata metadata, TrieLayoutDescriptor layout, List<Segment> segments) {
    super(KIND_TRIE_ROWS);
    if (hasNoMetadata(metadata) != (layout == null)) {
      throw new IllegalArgumentException(
          "TRIE_ROWS layout must be omitted exactly when NO_METADATA is set");
    }
    this.metadata = metadata;
    this.layout = layout;
    this.segments = Collections.unmodifiableList(new ArrayList<>(segments));
    if (this.segments.size() != 1 && hasRowOrder()) {
      throw new IllegalArgumentException(
          "HAS_ROW_ORDER requires a single-segment TRIE_ROWS, got " + this.segments.size());
    }
  }

  private static boolean hasNoMetadata(RowsMetadata metadata) {
    return (metadata.flags & ProtocolConstants.RowsFlag.NO_METADATA) != 0;
  }

  /** Whether any segment carries {@link #SEGMENT_FLAG_HAS_ROW_ORDER}. */
  public boolean hasRowOrder() {
    for (int i = 0; i < segments.size(); i++) {
      if (segments.get(i).hasRowOrder()) {
        return true;
      }
    }
    return false;
  }

  public RowsMetadata getMetadata() {
    return metadata;
  }

  public int totalRowCount() {
    int total = 0;
    for (int i = 0; i < segments.size(); i++) {
      total = Math.addExact(total, segments.get(i).segmentRowCount);
    }
    return total;
  }

  /**
   * Returns a lazy {@link CountingIterator} yielding immutable {@link DefaultRow} instances backed
   * by zero-copy read-only slices of each segment's owned {@code liveTrieBytes}.
   *
   * @param layout the layout of this response: {@link #layout}, or the cached one if it is null.
   */
  public CountingIterator<Row> rowIterator(
      TrieLayoutDescriptor layout, ColumnDefinitions definitions, InternalDriverContext context) {
    if (layout.projectionSlots.size() != definitions.size()) {
      throw new IllegalArgumentException(
          "TRIE_ROWS layout has "
              + layout.projectionSlots.size()
              + " projection slots for "
              + definitions.size()
              + " result columns");
    }
    return new TrieRowIterator(this, layout, definitions, context);
  }

  @Override
  public String toString() {
    return "TRIE_ROWS(" + totalRowCount() + " rows, " + segments.size() + " segments)";
  }

  public static final class SubCodec extends Result.SubCodec {
    public SubCodec(int protocolVersion) {
      super(KIND_TRIE_ROWS, protocolVersion);
    }

    @Override
    public <B> void encode(B dest, Message message, PrimitiveCodec<B> encoder) {
      TrieRows msg = (TrieRows) message;
      msg.metadata.encode(dest, encoder, false, protocolVersion);
      if (msg.layout != null) {
        msg.layout.encode(dest, encoder, protocolVersion);
      }
      VIntCoding.writeUnsignedVInt32(msg.segments.size(), dest, encoder);
      for (int i = 0; i < msg.segments.size(); i++) {
        Segment seg = msg.segments.get(i);
        encoder.writeByte(seg.segmentFlags, dest);
        VIntCoding.writeUnsignedVInt32(seg.segmentRowCount, dest, encoder);
        if (seg.isSinglePartition()) {
          int pkLen = seg.singlePartitionKey == null ? 0 : seg.singlePartitionKey.remaining();
          VIntCoding.writeUnsignedVInt32(pkLen, dest, encoder);
          if (pkLen > 0) {
            ByteBuffer dup = seg.singlePartitionKey.duplicate();
            if (dest instanceof ByteBuf) {
              ((ByteBuf) dest).writeBytes(dup);
            } else {
              for (int k = 0; k < pkLen; k++) {
                encoder.writeByte(dup.get(), dest);
              }
            }
          }
        }
        if (seg.hasColumnRemap()) {
          writeColumnMap(seg.staticTrieColIds, seg.staticResultSlots, dest, encoder);
          writeColumnMap(seg.regularTrieColIds, seg.regularResultSlots, dest, encoder);
        }
        VIntCoding.writeUnsignedVInt32(seg.liveTrieBytes.length, dest, encoder);
        if (dest instanceof ByteBuf) {
          ((ByteBuf) dest).writeBytes(seg.liveTrieBytes);
        } else {
          for (int b = 0; b < seg.liveTrieBytes.length; b++) {
            encoder.writeByte(seg.liveTrieBytes[b], dest);
          }
        }
        if (seg.hasRowOrder()) {
          for (int k = 0; k < seg.rowOrder.length; k++) {
            VIntCoding.writeUnsignedVInt32(seg.rowOrder[k], dest, encoder);
          }
        }
      }
    }

    private static <B> void writeColumnMap(
        int[] trieColIds, int[] resultSlots, B dest, PrimitiveCodec<B> encoder) {
      VIntCoding.writeUnsignedVInt32(trieColIds.length, dest, encoder);
      for (int k = 0; k < trieColIds.length; k++) {
        VIntCoding.writeUnsignedVInt32(trieColIds[k], dest, encoder);
        VIntCoding.writeUnsignedVInt32(resultSlots[k], dest, encoder);
      }
    }

    @Override
    public int encodedSize(Message message) {
      TrieRows msg = (TrieRows) message;
      int size = msg.metadata.encodedSize(false, protocolVersion);
      if (msg.layout != null) {
        size += msg.layout.encodedSize(protocolVersion);
      }
      size += VIntCoding.computeUnsignedVIntSize(msg.segments.size());
      for (int i = 0; i < msg.segments.size(); i++) {
        Segment seg = msg.segments.get(i);
        size += 1 + VIntCoding.computeUnsignedVIntSize(seg.segmentRowCount);
        if (seg.isSinglePartition()) {
          int pkLen = seg.singlePartitionKey == null ? 0 : seg.singlePartitionKey.remaining();
          size += VIntCoding.computeUnsignedVIntSize(pkLen) + pkLen;
        }
        if (seg.hasColumnRemap()) {
          size += columnMapSize(seg.staticTrieColIds, seg.staticResultSlots);
          size += columnMapSize(seg.regularTrieColIds, seg.regularResultSlots);
        }
        size +=
            VIntCoding.computeUnsignedVIntSize(seg.liveTrieBytes.length) + seg.liveTrieBytes.length;
        if (seg.hasRowOrder()) {
          for (int k = 0; k < seg.rowOrder.length; k++) {
            size += VIntCoding.computeUnsignedVIntSize(seg.rowOrder[k]);
          }
        }
      }
      return size;
    }

    private static int columnMapSize(int[] trieColIds, int[] resultSlots) {
      int size = VIntCoding.computeUnsignedVIntSize(trieColIds.length);
      for (int k = 0; k < trieColIds.length; k++) {
        size += VIntCoding.computeUnsignedVIntSize(trieColIds[k]);
        size += VIntCoding.computeUnsignedVIntSize(resultSlots[k]);
      }
      return size;
    }

    @Override
    public <B> Message decode(B source, PrimitiveCodec<B> decoder) {
      RowsMetadata metadata = RowsMetadata.decode(source, decoder, false, protocolVersion);
      TrieLayoutDescriptor layout =
          hasNoMetadata(metadata)
              ? null
              : TrieLayoutDescriptor.decode(source, decoder, protocolVersion);
      int segmentCount = VIntCoding.readUnsignedVInt32(source, decoder);
      checkCountWithinSource(source, segmentCount, "segmentCount");
      List<Segment> segments = new ArrayList<>(Math.min(segmentCount, 64));
      for (int i = 0; i < segmentCount; i++) {
        byte flags = decoder.readByte(source);
        if ((flags & ~KNOWN_SEGMENT_FLAGS) != 0) {
          throw new IllegalArgumentException(
              "Unknown TRIE_ROWS segment flags: 0x" + Integer.toHexString(flags & 0xFF));
        }
        if ((flags & SEGMENT_FLAG_HAS_ROW_ORDER) != 0 && segmentCount != 1) {
          throw new IllegalArgumentException(
              "HAS_ROW_ORDER requires a single-segment TRIE_ROWS, got " + segmentCount);
        }
        int rowCount = VIntCoding.readUnsignedVInt32(source, decoder);
        ByteBuffer singlePk = null;
        if ((flags & SEGMENT_FLAG_SINGLE_PARTITION) != 0) {
          int pkLen = VIntCoding.readUnsignedVInt32(source, decoder);
          byte[] pkBytes = readExactBytes(source, decoder, pkLen);
          singlePk = ByteBuffer.wrap(pkBytes);
        }

        int[] sTrie = NO_IDS;
        int[] sSlots = NO_IDS;
        int[] rTrie = NO_IDS;
        int[] rSlots = NO_IDS;
        if ((flags & SEGMENT_FLAG_HAS_COLUMN_REMAP) != 0) {
          int staticCount = VIntCoding.readUnsignedVInt32(source, decoder);
          checkCountWithinSource(source, staticCount * 2L, "staticColumnMap");
          checkColumnMapCount(staticCount, layout);
          sTrie = new int[staticCount];
          sSlots = new int[staticCount];
          for (int s = 0; s < staticCount; s++) {
            sTrie[s] = VIntCoding.readUnsignedVInt32(source, decoder);
            sSlots[s] = VIntCoding.readUnsignedVInt32(source, decoder);
          }

          int regularCount = VIntCoding.readUnsignedVInt32(source, decoder);
          checkCountWithinSource(source, regularCount * 2L, "regularColumnMap");
          checkColumnMapCount(regularCount, layout);
          rTrie = new int[regularCount];
          rSlots = new int[regularCount];
          for (int r = 0; r < regularCount; r++) {
            rTrie[r] = VIntCoding.readUnsignedVInt32(source, decoder);
            rSlots[r] = VIntCoding.readUnsignedVInt32(source, decoder);
          }
          if (layout != null) {
            boolean[] mapped = new boolean[layout.projectionSlots.size()];
            checkResultSlots(sSlots, mapped);
            checkResultSlots(rSlots, mapped);
          }
        }

        int trieLen = VIntCoding.readUnsignedVInt32(source, decoder);
        byte[] trieBytes = readExactBytes(source, decoder, trieLen);
        int[] rowOrder = null;
        if ((flags & SEGMENT_FLAG_HAS_ROW_ORDER) != 0) {
          checkCountWithinSource(source, rowCount, "rowOrder");
          rowOrder = new int[rowCount];
          for (int k = 0; k < rowCount; k++) {
            rowOrder[k] = VIntCoding.readUnsignedVInt32(source, decoder);
          }
        }
        segments.add(
            new Segment(
                flags, rowCount, singlePk, sTrie, sSlots, rTrie, rSlots, trieBytes, rowOrder));
      }
      return new TrieRows(metadata, layout, segments);
    }

    /** A column map has at most one entry per projection slot. */
    private static void checkColumnMapCount(int count, TrieLayoutDescriptor layout) {
      if (layout != null && count > layout.projectionSlots.size()) {
        throw new IllegalArgumentException(
            "TRIE_ROWS column map has "
                + count
                + " entries for "
                + layout.projectionSlots.size()
                + " projection slots");
      }
    }

    private static void checkResultSlots(int[] resultSlots, boolean[] mapped) {
      int slotCount = mapped.length;
      for (int k = 0; k < resultSlots.length; k++) {
        int slot = resultSlots[k];
        if (slot < 0 || slot >= slotCount) {
          throw new IllegalArgumentException(
              "TRIE_ROWS column remap slot " + slot + " out of range for " + slotCount);
        }
        if (mapped[slot]) {
          throw new IllegalArgumentException("Duplicate TRIE_ROWS column remap slot " + slot);
        }
        mapped[slot] = true;
      }
    }

    private static <B> void checkCountWithinSource(B source, long minBytes, String fieldName) {
      if (minBytes < 0) {
        throw new IllegalArgumentException("Negative " + fieldName + " in TRIE_ROWS");
      }
      if (source instanceof ByteBuf && minBytes > ((ByteBuf) source).readableBytes()) {
        throw new IllegalArgumentException("Truncated " + fieldName + " in TRIE_ROWS");
      }
    }

    private static <B> byte[] readExactBytes(B source, PrimitiveCodec<B> decoder, int len) {
      if (len < 0) {
        throw new IllegalArgumentException("Negative byte length in TRIE_ROWS: " + len);
      }
      if (len == 0) {
        return new byte[0];
      }
      if (source instanceof ByteBuf) {
        ByteBuf bb = (ByteBuf) source;
        if (len > bb.readableBytes()) {
          throw new IllegalArgumentException("Truncated byte payload in TRIE_ROWS: " + len);
        }
        byte[] out = new byte[len];
        bb.readBytes(out);
        return out;
      }
      B slice = decoder.readRetainedSlice(source, len);
      try {
        byte[] out = new byte[len];
        for (int i = 0; i < len; i++) {
          out[i] = decoder.readByte(slice);
        }
        return out;
      } finally {
        decoder.release(slice);
      }
    }
  }

  /** What a cell that is not there has in place of a {@link #slice}. */
  private static final long NO_SLICE = 0;

  /** Returns a range of the bytes of a trie: its start plus one, and its length in the low half. */
  private static long slice(int start, int end) {
    return (start + 1L) << 32 | (end - start);
  }

  private static int sliceStart(long slice) {
    return (int) (slice >>> 32) - 1;
  }

  private static int sliceLength(long slice) {
    return (int) slice;
  }

  /** Returns the position after the times that follow the header of a live cell. */
  private static int skipTimes(int header, byte[] buf, int pos, int end) {
    if ((header & FLAG_HAS_TIMES) == 0) {
      return pos;
    }
    pos = VIntCoding.skipUnsignedVInt(buf, pos, end); // tsDelta
    if ((header & FLAG_IS_EXPIRING) != 0) {
      pos = VIntCoding.skipUnsignedVInt(buf, pos, end); // ldtDelta
      pos = VIntCoding.skipUnsignedVInt(buf, pos, end); // ttlDelta
    }
    return pos;
  }

  /**
   * Goes through the cells of a complex column that is in one payload:
   *
   * <pre>
   * header, uvint count * 2, count * [ [cell header, times], path, value ]
   * </pre>
   *
   * The header has {@code HAS_ONLY_ROW_TIMES} if no cell has a header, and codes for the length
   * that all paths and that all values have, without which each path or value follows its own
   * length. If the header of the first cell has {@code IS_COMMON_HEADER}, the others have none. The
   * paths are in the serialized form of their type, and in its order.
   */
  private static final class PackedCells {
    private static final int HAS_ONLY_ROW_TIMES = 0x40;
    private static final int PATH_LENGTH_SHIFT = 3;
    private static final int LENGTH_MASK = 7;
    private static final int IS_COMMON_HEADER = 0x10;

    /** The lengths by their code. Those of code 0 are written with each path or value. */
    private static final int[] LENGTHS = {-1, 0, 1, 2, 4, 8, 16};

    final int count;
    private final byte[] buf;
    private final int end;
    private final int commonPathLength;
    private final int commonValueLength;
    private boolean hasCellHeader;
    private int pos;
    private int remaining;

    /** The path and value of the current cell. */
    long path;

    long value;

    PackedCells(byte[] buf, long payload) {
      this.buf = buf;
      int start = sliceStart(payload);
      this.end = start + sliceLength(payload);
      int header = buf[start];
      this.hasCellHeader = (header & HAS_ONLY_ROW_TIMES) == 0;
      this.commonPathLength = commonLength(header >> PATH_LENGTH_SHIFT);
      this.commonValueLength = commonLength(header);
      this.pos = start + 1;
      long number = readUnsignedVInt();
      // A cell can take no space, as an empty element of a set does, but then it is the only one.
      if (number <= 0 || number >>> 1 > end - start) {
        throw new IllegalArgumentException("Invalid number of packed cells: " + number);
      }
      if ((number & 1) != 0) {
        throw new IllegalArgumentException("Deletion in the packed cells of a live trie");
      }
      this.count = (int) (number >>> 1);
      this.remaining = count;
    }

    static void validate(byte[] buf, long payload) {
      PackedCells cells = new PackedCells(buf, payload);
      while (cells.next()) {}
    }

    private static int commonLength(int code) {
      code &= LENGTH_MASK;
      if (code == LENGTHS.length) {
        throw new IllegalArgumentException("Invalid length code of packed cells: " + code);
      }
      return LENGTHS[code];
    }

    boolean next() {
      if (remaining == 0) {
        if (pos != end) {
          throw new IllegalArgumentException((end - pos) + " bytes after the last packed cell");
        }
        return false;
      }
      remaining--;
      if (hasCellHeader) {
        int header = pos < end ? buf[pos++] : 0;
        if ((header & ~FLAGS_MASK) != TYPE_CELL || (header & FLAG_IS_DELETED) != 0) {
          throw new IllegalArgumentException(
              "Invalid header of a packed cell: 0x" + Integer.toHexString(header & 0xFF));
        }
        if ((header & IS_COMMON_HEADER) != 0) {
          if (remaining != count - 1) {
            throw new IllegalArgumentException("Common header after the first packed cell");
          }
          hasCellHeader = false;
        }
        pos = skipTimes(header, buf, pos, end);
      }
      path = readBytes(commonPathLength);
      value = readBytes(commonValueLength);
      return true;
    }

    private long readUnsignedVInt() {
      VIntCoding.ByteCursor in = new VIntCoding.ByteCursor(buf, pos, end);
      long number = in.readUnsignedVInt();
      pos = in.pos;
      return number;
    }

    private long readBytes(int commonLength) {
      long length = commonLength >= 0 ? commonLength : readUnsignedVInt();
      if (length < 0 || length > end - pos) {
        throw new IllegalArgumentException("Truncated packed cell of " + length + " bytes");
      }
      int start = pos;
      pos += (int) length;
      return slice(start, pos);
    }
  }

  /**
   * Lazy segment-by-segment row iterator decoding live tries into immutable {@link DefaultRow}s.
   */
  private static final class TrieRowIterator extends CountingIterator<Row> {
    private final TrieRows trieRows;
    private final ColumnDefinitions definitions;
    private final InternalDriverContext context;
    private final TrieLayoutDescriptor layout;

    private int segIdx = 0;
    private Segment curSeg;
    private int emittedInCurrentSegment;
    // Rows of a HAS_ROW_ORDER segment, in trie order, emitted through curSeg.rowOrder.
    private Row[] decodedRows;
    private int rowOrderPos;
    private OnDiskTrieCursor cursor;
    private boolean hasPendingEntry;
    private final ByteComparableCodec.Peekable pathReader =
        new ByteComparableCodec.Peekable(new byte[0], 0, 0);

    // Trie columns of the current segment that feed projection slots, and for each slot the index
    // of its column in them, or -1.
    private MappedColumns staticColumns;
    private MappedColumns regularColumns;
    private int[] slotColumns;
    private final boolean hasRegularComplexSlots;

    // Current partition state. partitionKeyEnd is the length of the partition key in the cursor's
    // path, or -1 outside of a partition.
    private int partitionKeyEnd;
    private ByteBuffer[] currentPkComps;
    private long[] staticCells;
    private List<ComplexCell>[] staticComplexCells;
    // Values of the partition key and static slots, shared by the rows of the partition; null when
    // they have to be built again.
    private ByteBuffer[] partitionValues;
    private boolean partitionHadStaticData;
    private boolean partitionEmittedRegularRow;
    private boolean emittedStaticOnlyForCurrentPartition;

    // Clustering of the last regular row, the path position where each component ends, and how many
    // leading components the cursor's path still has.
    private ByteBuffer[] clustering;
    private final int[] clusteringEnds;
    private int sharedComponents;

    private List<ComplexCell>[] rowComplexCells;

    /** The trie columns of one kind that feed projection slots, by ascending id. */
    private static final class MappedColumns {
      final int[] ids;
      final RawType[] cellPathTypes;

      MappedColumns(int[] trieColIds) {
        int[] sorted = trieColIds.clone();
        Arrays.sort(sorted);
        int count = 0;
        for (int i = 0; i < sorted.length; i++) {
          if (i == 0 || sorted[i] != sorted[i - 1]) {
            sorted[count++] = sorted[i];
          }
        }
        this.ids = count == sorted.length ? sorted : Arrays.copyOf(sorted, count);
        this.cellPathTypes = new RawType[count];
      }

      /** Returns the index of a trie column id, or a negative value if no slot uses it. */
      int indexOf(int id) {
        return id >= 0 && id < ids.length && ids[id] == id ? id : Arrays.binarySearch(ids, id);
      }
    }

    private static final class ComplexCell {
      final ByteBuffer path;
      final long value;

      ComplexCell(ByteBuffer path, long value) {
        this.path = path;
        this.value = value;
      }
    }

    /** The values of one row. The buffer of a simple regular cell is created when it is read. */
    private static final class RowValues extends AbstractList<ByteBuffer> {
      private final TrieLayoutDescriptor layout;
      private final int[] slotColumns;
      private final byte[] trieBytes;
      private final ByteBuffer[] partitionValues;
      // The remaining fields are null on a row that only has static data.
      private final ByteBuffer[] clustering;
      private final long[] cells;
      // Assembled complex regular columns by slot, or null if there are none.
      private final ByteBuffer[] complexValues;

      RowValues(
          TrieLayoutDescriptor layout,
          int[] slotColumns,
          byte[] trieBytes,
          ByteBuffer[] partitionValues,
          ByteBuffer[] clustering,
          long[] cells,
          ByteBuffer[] complexValues) {
        this.layout = layout;
        this.slotColumns = slotColumns;
        this.trieBytes = trieBytes;
        this.partitionValues = partitionValues;
        this.clustering = clustering;
        this.cells = cells;
        this.complexValues = complexValues;
      }

      @Override
      public ByteBuffer get(int i) {
        TrieLayoutDescriptor.ProjectionSlot slot = layout.projectionSlots.get(i);
        ByteBuffer value;
        switch (slot.sourceKind) {
          case TrieLayoutDescriptor.SOURCE_CK_COMP:
            value = clustering == null ? null : clustering[slot.index];
            break;
          case TrieLayoutDescriptor.SOURCE_REGULAR_SIMPLE:
            int column = slotColumns[i];
            return cells == null || column < 0 ? null : cellValue(trieBytes, cells[column]);
          case TrieLayoutDescriptor.SOURCE_REGULAR_COMPLEX:
            value = complexValues == null ? null : complexValues[i];
            break;
          default:
            value = partitionValues[i];
            break;
        }
        return value == null ? null : value.asReadOnlyBuffer();
      }

      @Override
      public int size() {
        return layout.projectionSlots.size();
      }
    }

    TrieRowIterator(
        TrieRows trieRows,
        TrieLayoutDescriptor layout,
        ColumnDefinitions definitions,
        InternalDriverContext context) {
      super(trieRows.totalRowCount());
      this.trieRows = trieRows;
      this.definitions = definitions;
      this.context = context;
      this.layout = layout;
      this.clusteringEnds = new int[layout.clusteringComponents.size()];
      boolean hasRegularComplexSlots = false;
      for (int i = 0; i < layout.projectionSlots.size(); i++) {
        hasRegularComplexSlots |=
            layout.projectionSlots.get(i).sourceKind == TrieLayoutDescriptor.SOURCE_REGULAR_COMPLEX;
      }
      this.hasRegularComplexSlots = hasRegularComplexSlots;
    }

    @Override
    protected Row computeNext() {
      while (true) {
        if (curSeg == null) {
          if (segIdx >= trieRows.segments.size()) {
            return endOfData();
          }
          initSegment(trieRows.segments.get(segIdx++));
          if (curSeg.rowOrder != null) {
            decodeAllRowsOfCurrentSegment();
          }
        }

        if (decodedRows != null) {
          if (rowOrderPos < decodedRows.length) {
            return decodedRows[curSeg.rowOrder[rowOrderPos++]];
          }
          decodedRows = null;
          curSeg = null;
          continue;
        }

        Row next = nextCountedRow();
        if (next != null) {
          return next;
        }
        curSeg = null;
      }
    }

    private void decodeAllRowsOfCurrentSegment() {
      Row[] rows = new Row[curSeg.segmentRowCount];
      Row next;
      while ((next = nextCountedRow()) != null) {
        rows[emittedInCurrentSegment - 1] = next;
      }
      this.decodedRows = rows;
      this.rowOrderPos = 0;
    }

    /**
     * Returns the next row of the current segment in trie order, or null once the segment is
     * exhausted and its declared row count matched.
     */
    private Row nextCountedRow() {
      Row next = nextRowInCurrentSegment();
      if (next != null) {
        emittedInCurrentSegment++;
        if (emittedInCurrentSegment > curSeg.segmentRowCount) {
          throw new IllegalStateException(
              "TRIE_ROWS segment emitted more rows than declared (" + curSeg.segmentRowCount + ")");
        }
        return next;
      }
      if (emittedInCurrentSegment != curSeg.segmentRowCount) {
        throw new IllegalStateException(
            "TRIE_ROWS segment row count mismatch: expected "
                + curSeg.segmentRowCount
                + ", decoded "
                + emittedInCurrentSegment);
      }
      return null;
    }

    private void initSegment(Segment seg) {
      this.curSeg = seg;
      this.emittedInCurrentSegment = 0;
      this.slotColumns = new int[layout.projectionSlots.size()];
      Arrays.fill(slotColumns, -1);
      this.staticColumns = mapColumns(seg, true);
      this.regularColumns = mapColumns(seg, false);
      this.rowComplexCells = newCellLists(regularColumns.ids.length);
      startPartition(null, -1);

      if (!seg.isSinglePartition() && seg.isReversed()) {
        throw new IllegalArgumentException(
            "REVERSED flag is not supported on multi-partition TRIE_ROWS segments");
      }
      // Both server trie writers finish with the root node last.
      int rootPos = seg.liveTrieBytes.length;
      if (rootPos == 0) {
        this.cursor = null;
        this.hasPendingEntry = false;
        return;
      }

      if (seg.isSinglePartition()) {
        startPartition(
            ByteComparableCodec.unpackPartitionKey(
                seg.singlePartitionKey, layout.partitionKeyTypes.size()),
            0);
        if (seg.isReversed()) {
          // The static row comes last in descending order, but the regular rows have its values.
          loadStaticRow(new OnDiskTrieCursor(seg.liveTrieBytes, rootPos, false));
        }
      }
      this.cursor = new OnDiskTrieCursor(seg.liveTrieBytes, rootPos, seg.isReversed());
      this.hasPendingEntry = this.cursor.nextPayload();
    }

    /** Reads the static row of a single partition, whose path sorts before all other rows. */
    private void loadStaticRow(OnDiskTrieCursor staticCursor) {
      while (staticCursor.nextPayload()) {
        if (staticCursor.pathLength() > 0) {
          if ((staticCursor.pathBytes()[0] & 0xFF) != ByteComparableCodec.EXCLUDED) {
            return;
          }
          if (isCell(payloadType(staticCursor))) {
            recordStaticCell(staticCursor, 1);
          }
        }
      }
    }

    private void startPartition(ByteBuffer[] pkComps, int keyEnd) {
      this.currentPkComps = pkComps;
      this.partitionKeyEnd = keyEnd;
      this.sharedComponents = 0;
      this.staticCells = new long[staticColumns.ids.length];
      this.staticComplexCells = newCellLists(staticColumns.ids.length);
      this.partitionValues = null;
      this.partitionHadStaticData = false;
      this.partitionEmittedRegularRow = false;
      this.emittedStaticOnlyForCurrentPartition = false;
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private static List<ComplexCell>[] newCellLists(int count) {
      return new List[count];
    }

    private MappedColumns mapColumns(Segment seg, boolean isStatic) {
      int[] trieColIds = isStatic ? seg.staticTrieColIds : seg.regularTrieColIds;
      int[] resultSlots = isStatic ? seg.staticResultSlots : seg.regularResultSlots;
      if (!seg.hasColumnRemap()) {
        int slotCount = layout.projectionSlots.size();
        trieColIds = new int[slotCount];
        resultSlots = new int[slotCount];
        int count = 0;
        for (int i = 0; i < slotCount; i++) {
          TrieLayoutDescriptor.ProjectionSlot slot = layout.projectionSlots.get(i);
          if (isStatic ? slot.isStatic() : slot.isRegular()) {
            trieColIds[count] = count;
            resultSlots[count++] = i;
          }
        }
        trieColIds = Arrays.copyOf(trieColIds, count);
      }
      MappedColumns columns = new MappedColumns(trieColIds);
      for (int k = 0; k < trieColIds.length; k++) {
        int slotIdx = resultSlots[k];
        if (slotIdx < 0 || slotIdx >= slotColumns.length) {
          throw new IllegalArgumentException(
              "TRIE_ROWS column remap slot " + slotIdx + " out of range for " + slotColumns.length);
        }
        TrieLayoutDescriptor.ProjectionSlot slot = layout.projectionSlots.get(slotIdx);
        if (isStatic ? !slot.isStatic() : !slot.isRegular()) {
          throw new IllegalArgumentException(
              "TRIE_ROWS "
                  + (isStatic ? "static" : "regular")
                  + " column remap targets slot "
                  + slotIdx
                  + " of source kind "
                  + slot.sourceKind);
        }
        if (slotColumns[slotIdx] != -1) {
          throw new IllegalArgumentException("Duplicate TRIE_ROWS column remap slot " + slotIdx);
        }
        int column = columns.indexOf(trieColIds[k]);
        slotColumns[slotIdx] = column;
        if (columns.cellPathTypes[column] == null) {
          columns.cellPathTypes[column] = slot.cellPathType;
        }
      }
      return columns;
    }

    private static int payloadType(OnDiskTrieCursor cursor) {
      int header = cursor.payloadHeader();
      if (header >= TYPE_PACKED_CELLS) {
        return TYPE_PACKED_CELLS;
      }
      int type = header <= FLAGS_MASK ? header : header & ~FLAGS_MASK;
      if (type > TYPE_CELL) {
        throw new IllegalArgumentException(
            "Unknown TRIE_ROWS payload: 0x" + Integer.toHexString(header));
      }
      return type;
    }

    private static boolean isCell(int payloadType) {
      return payloadType >= TYPE_CELL;
    }

    private void advance() {
      hasPendingEntry = cursor.nextPayload();
      int shared = cursor.sharedLength();
      if (shared < partitionKeyEnd) {
        partitionKeyEnd = -1;
      }
      // The byte after a component decides whether an escaped zero ends it, so it has to be shared
      // too.
      while (sharedComponents > 0 && clusteringEnds[sharedComponents - 1] >= shared) {
        sharedComponents--;
      }
    }

    private Row nextRowInCurrentSegment() {
      while (hasPendingEntry) {
        int type = payloadType(cursor);
        if (type == TYPE_PARTITION_MARKER || type == TYPE_PARTITION_DATA) {
          if (!curSeg.isSinglePartition()) {
            // Emit a pending static-only partition before switching to the next partition.
            if (hasPendingStaticOnlyRow()) {
              return buildStaticOnlyRow();
            }
            pathReader.reset(cursor.pathBytes(), 0, cursor.pathLength());
            ByteBuffer rawPk =
                ByteComparableCodec.decodeDecoratedKeyRawPk(layout.partitionerId, pathReader);
            startPartition(
                ByteComparableCodec.unpackPartitionKey(rawPk, layout.partitionKeyTypes.size()),
                pathReader.pos());
          }
          advance();
        } else if (type == TYPE_LIVENESS || type == TYPE_EMPTY_LIVENESS) {
          int rowStart = partitionKeyEnd;
          if (rowStart < 0) {
            throw new IllegalArgumentException("TRIE_ROWS row outside of a partition");
          }
          if (rowStart < cursor.pathLength()
              && (cursor.pathBytes()[rowStart] & 0xFF) == ByteComparableCodec.EXCLUDED) {
            readStaticRow(rowStart + 1);
          } else {
            return readRegularRow(rowStart);
          }
        } else {
          // Skip any other unexpected marker cleanly.
          advance();
        }
      }

      // End of segment: check if current partition had static-only data with no regular rows.
      return hasPendingStaticOnlyRow() ? buildStaticOnlyRow() : null;
    }

    private void readStaticRow(int prefixEnd) {
      advance();
      while (hasPendingEntry && cursor.sharedLength() >= prefixEnd) {
        // Reversed segments have their static row loaded up front.
        if (!curSeg.isReversed() && isCell(payloadType(cursor))) {
          recordStaticCell(cursor, prefixEnd);
        }
        advance();
      }
    }

    private Row readRegularRow(int rowStart) {
      ByteBuffer[] ckComps = new ByteBuffer[clusteringEnds.length];
      int decodeStart = rowStart;
      if (sharedComponents > 0) {
        System.arraycopy(clustering, 0, ckComps, 0, sharedComponents);
        decodeStart = clusteringEnds[sharedComponents - 1];
      }
      pathReader.reset(cursor.pathBytes(), decodeStart, cursor.pathLength());
      ByteComparableCodec.decodeClustering(
          layout.clusteringComponents, pathReader, sharedComponents, ckComps, clusteringEnds);
      clustering = ckComps;
      sharedComponents = ckComps.length;
      int prefixEnd = pathReader.pos();

      long[] cells = new long[regularColumns.ids.length];
      advance();
      while (hasPendingEntry && cursor.sharedLength() >= prefixEnd) {
        if (isCell(payloadType(cursor))) {
          recordCell(cursor, prefixEnd, regularColumns, cells, rowComplexCells);
        }
        advance();
      }
      partitionEmittedRegularRow = true;
      return buildRow(
          ckComps, cells, hasRegularComplexSlots ? assembleRowComplexValues(cells) : null);
    }

    private void recordStaticCell(OnDiskTrieCursor cursor, int columnStart) {
      partitionHadStaticData = true;
      partitionValues = null;
      recordCell(cursor, columnStart, staticColumns, staticCells, staticComplexCells);
    }

    private void recordCell(
        OnDiskTrieCursor cursor,
        int columnStart,
        MappedColumns columns,
        long[] cells,
        List<ComplexCell>[] complexCells) {
      pathReader.reset(cursor.pathBytes(), columnStart, cursor.pathLength());
      long trieColId = ByteComparableCodec.decodeUnsignedVarInt(pathReader);
      if (trieColId < 0 || trieColId > Integer.MAX_VALUE) {
        throw new IllegalArgumentException("Trie column id out of range: " + trieColId);
      }
      int column = columns.indexOf((int) trieColId);

      byte[] buf = cursor.backingBuffer();
      int header = cursor.payloadHeader();
      int start = cursor.payloadStart();
      int end = start + cursor.payloadLength();
      RawType cellPathType = column < 0 ? null : columns.cellPathTypes[column];
      if (header >= TYPE_PACKED_CELLS) {
        if (pathReader.remaining() > 0 || (column >= 0 && cellPathType == null)) {
          throw new IllegalArgumentException("Packed cells outside of a complex column");
        }
        long packed = slice(start - 1, end);
        if (column < 0) {
          PackedCells.validate(buf, packed);
        } else {
          cells[column] = packed; // validated when its value is assembled
        }
        return;
      }
      if (column < 0) {
        return; // unprojected column
      }
      if ((header & FLAG_IS_DELETED) != 0) {
        throw new IllegalArgumentException("Deleted cell in a live trie");
      }
      long value = slice(skipTimes(header, buf, start, end), end);

      if (cellPathType == null) {
        if (pathReader.remaining() == 0) {
          cells[column] = value;
        }
      } else if (pathReader.remaining() > 0) {
        if (complexCells[column] == null) {
          complexCells[column] = new ArrayList<>(4);
        }
        complexCells[column].add(
            new ComplexCell(ByteComparableCodec.decodeCellPath(cellPathType, pathReader), value));
      }
    }

    /** Returns the value of a cell, or null if there is none. */
    private static ByteBuffer cellValue(byte[] trieBytes, long cell) {
      return cell == NO_SLICE
          ? null
          : ByteBuffer.wrap(trieBytes, sliceStart(cell), sliceLength(cell))
              .slice()
              .asReadOnlyBuffer();
    }

    private boolean hasPendingStaticOnlyRow() {
      return currentPkComps != null
          && partitionHadStaticData
          && !partitionEmittedRegularRow
          && !emittedStaticOnlyForCurrentPartition;
    }

    private Row buildStaticOnlyRow() {
      emittedStaticOnlyForCurrentPartition = true;
      return buildRow(null, null, null);
    }

    private Row buildRow(ByteBuffer[] ckComps, long[] cells, ByteBuffer[] complexValues) {
      if (partitionValues == null) {
        partitionValues = buildPartitionValues();
      }
      return new DefaultRow(
          definitions,
          new RowValues(
              layout,
              slotColumns,
              curSeg.liveTrieBytes,
              partitionValues,
              ckComps,
              cells,
              complexValues),
          context);
    }

    private ByteBuffer[] buildPartitionValues() {
      ByteBuffer[] values = new ByteBuffer[slotColumns.length];
      for (int i = 0; i < values.length; i++) {
        TrieLayoutDescriptor.ProjectionSlot slot = layout.projectionSlots.get(i);
        int column = slotColumns[i];
        if (slot.sourceKind == TrieLayoutDescriptor.SOURCE_PK_COMP) {
          values[i] = currentPkComps[slot.index];
        } else if (slot.sourceKind == TrieLayoutDescriptor.SOURCE_STATIC_SIMPLE && column >= 0) {
          values[i] = cellValue(curSeg.liveTrieBytes, staticCells[column]);
        } else if (slot.sourceKind == TrieLayoutDescriptor.SOURCE_STATIC_COMPLEX && column >= 0) {
          values[i] = assembleComplex(i, staticCells[column], staticComplexCells[column]);
        }
      }
      return values;
    }

    private ByteBuffer[] assembleRowComplexValues(long[] rowCells) {
      if (curSeg.isReversed()) {
        // Reversed cursor visits cell paths in descending order; restore ascending OSS50 order.
        for (List<ComplexCell> cells : rowComplexCells) {
          if (cells != null) {
            Collections.reverse(cells);
          }
        }
      }
      ByteBuffer[] values = new ByteBuffer[slotColumns.length];
      for (int i = 0; i < values.length; i++) {
        TrieLayoutDescriptor.ProjectionSlot slot = layout.projectionSlots.get(i);
        if (slot.sourceKind == TrieLayoutDescriptor.SOURCE_REGULAR_COMPLEX && slotColumns[i] >= 0) {
          values[i] = assembleComplex(i, rowCells[slotColumns[i]], rowComplexCells[slotColumns[i]]);
        }
      }
      for (List<ComplexCell> cells : rowComplexCells) {
        if (cells != null) {
          cells.clear();
        }
      }
      return values;
    }

    /**
     * Returns the serialized value of the complex column in a slot, or null if it has no cells.
     *
     * @param packed the payload with all cells of the column, or {@code NO_SLICE} if they are in
     *     {@code cells}.
     */
    private ByteBuffer assembleComplex(int slotIdx, long packed, List<ComplexCell> cells) {
      byte[] trieBytes = curSeg.liveTrieBytes;
      byte kind = layout.projectionSlots.get(slotIdx).complexKind;
      if (packed != NO_SLICE) {
        return kind == TrieLayoutDescriptor.COMPLEX_UDT
            ? assemblePackedUdt(trieBytes, packed, definitions.get(slotIdx))
            : assemblePacked(trieBytes, packed, kind);
      }
      if (cells == null || cells.isEmpty()) {
        return null;
      }
      if (kind == TrieLayoutDescriptor.COMPLEX_UDT) {
        return assembleUdt(cells, trieBytes, definitions.get(slotIdx));
      }
      boolean hasPaths = kind != TrieLayoutDescriptor.COMPLEX_LIST;
      boolean hasValues = kind != TrieLayoutDescriptor.COMPLEX_SET;
      int size = 4;
      for (int i = 0; i < cells.size(); i++) {
        ComplexCell c = cells.get(i);
        size += (hasPaths ? 4 + c.path.remaining() : 0);
        size += (hasValues ? 4 + sliceLength(c.value) : 0);
      }
      ByteBuffer out = ByteBuffer.allocate(size);
      out.putInt(cells.size());
      for (int i = 0; i < cells.size(); i++) {
        ComplexCell c = cells.get(i);
        if (hasPaths) {
          out.putInt(c.path.remaining()).put(c.path.duplicate());
        }
        if (hasValues) {
          writeSlice(out, trieBytes, c.value);
        }
      }
      out.flip();
      return out;
    }

    private static ByteBuffer assemblePacked(byte[] trieBytes, long packed, byte kind) {
      boolean hasPaths = kind != TrieLayoutDescriptor.COMPLEX_LIST;
      boolean hasValues = kind != TrieLayoutDescriptor.COMPLEX_SET;
      long size = 4;
      PackedCells cells = new PackedCells(trieBytes, packed);
      while (cells.next()) {
        size += (hasPaths ? 4 + sliceLength(cells.path) : 0);
        size += (hasValues ? 4 + sliceLength(cells.value) : 0);
      }
      ByteBuffer out = ByteBuffer.allocate(Math.toIntExact(size));
      cells = new PackedCells(trieBytes, packed);
      out.putInt(cells.count);
      while (cells.next()) {
        if (hasPaths) {
          writeSlice(out, trieBytes, cells.path);
        }
        if (hasValues) {
          writeSlice(out, trieBytes, cells.value);
        }
      }
      out.flip();
      return out;
    }

    private static ByteBuffer assemblePackedUdt(
        byte[] trieBytes, long packed, ColumnDefinition colDef) {
      PackedCells cells = new PackedCells(trieBytes, packed);
      long[] fields = new long[fieldCount(colDef)];
      while (cells.next()) {
        checkFieldIndexLength(sliceLength(cells.path));
        int start = sliceStart(cells.path);
        short idx = (short) (trieBytes[start] << 8 | trieBytes[start + 1] & 0xFF);
        fields = setField(fields, idx, cells.value);
      }
      return serializeUdt(fields, trieBytes);
    }

    private static ByteBuffer assembleUdt(
        List<ComplexCell> cells, byte[] trieBytes, ColumnDefinition colDef) {
      long[] fields = new long[fieldCount(colDef)];
      for (int i = 0; i < cells.size(); i++) {
        ByteBuffer path = cells.get(i).path;
        checkFieldIndexLength(path.remaining());
        fields = setField(fields, path.getShort(0), cells.get(i).value);
      }
      return serializeUdt(fields, trieBytes);
    }

    private static void checkFieldIndexLength(int length) {
      if (length != 2) {
        throw new IllegalArgumentException("UDT field index of " + length + " bytes");
      }
    }

    private static int fieldCount(ColumnDefinition colDef) {
      return colDef.getType() instanceof UserDefinedType
          ? ((UserDefinedType) colDef.getType()).getFieldTypes().size()
          : 0;
    }

    /** Returns {@code fields}, or a longer copy if they don't have the field yet. */
    private static long[] setField(long[] fields, short idx, long value) {
      if (idx < 0) {
        throw new IllegalArgumentException("Negative UDT field index: " + idx);
      }
      if (idx >= fields.length) {
        fields = Arrays.copyOf(fields, idx + 1);
      }
      fields[idx] = value;
      return fields;
    }

    private static ByteBuffer serializeUdt(long[] fields, byte[] trieBytes) {
      int size = 0;
      for (long field : fields) {
        size += 4 + sliceLength(field);
      }
      ByteBuffer out = ByteBuffer.allocate(size);
      for (long field : fields) {
        if (field == NO_SLICE) {
          out.putInt(-1);
        } else {
          writeSlice(out, trieBytes, field);
        }
      }
      out.flip();
      return out;
    }

    private static void writeSlice(ByteBuffer out, byte[] trieBytes, long slice) {
      int len = sliceLength(slice);
      out.putInt(len).put(trieBytes, sliceStart(slice), len);
    }
  }
}
