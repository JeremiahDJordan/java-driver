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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.datastax.oss.driver.api.core.DefaultConsistencyLevel;
import com.datastax.oss.driver.api.core.DefaultProtocolVersion;
import com.datastax.oss.driver.api.core.cql.BatchStatement;
import com.datastax.oss.driver.api.core.cql.BatchType;
import com.datastax.oss.driver.api.core.cql.BoundStatement;
import com.datastax.oss.driver.api.core.cql.ColumnDefinition;
import com.datastax.oss.driver.api.core.cql.ColumnDefinitions;
import com.datastax.oss.driver.api.core.cql.Row;
import com.datastax.oss.driver.api.core.data.CqlVector;
import com.datastax.oss.driver.api.core.type.codec.TypeCodec;
import com.datastax.oss.driver.api.core.type.codec.TypeCodecs;
import com.datastax.oss.driver.api.core.type.codec.registry.CodecRegistry;
import com.datastax.oss.driver.internal.core.cql.DefaultColumnDefinition;
import com.datastax.oss.driver.internal.core.cql.DefaultColumnDefinitions;
import com.datastax.oss.driver.internal.core.cql.DefaultPreparedStatement;
import com.datastax.oss.driver.internal.core.cql.EmptyColumnDefinitions;
import com.datastax.oss.driver.internal.core.protocol.ByteBufPrimitiveCodec;
import com.datastax.oss.driver.internal.core.util.CountingIterator;
import com.datastax.oss.protocol.internal.Compressor;
import com.datastax.oss.protocol.internal.Frame;
import com.datastax.oss.protocol.internal.FrameCodec;
import com.datastax.oss.protocol.internal.ProtocolConstants;
import com.datastax.oss.protocol.internal.response.result.ColumnSpec;
import com.datastax.oss.protocol.internal.response.result.RawType;
import com.datastax.oss.protocol.internal.response.result.RowsMetadata;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.UnpooledByteBufAllocator;
import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import org.junit.Test;

public class TrieProtocolCodecAndCursorTest {

  @Test
  public void shouldRoundTripTrieProtocolV5Messages() {
    ByteBufPrimitiveCodec prim = new ByteBufPrimitiveCodec(UnpooledByteBufAllocator.DEFAULT);
    FrameCodec<ByteBuf> codec =
        new FrameCodec<>(prim, Compressor.none(), new TrieProtocolV5ClientCodecs());

    // 1. TrieMutation encode + decode
    TrieMutation mut =
        new TrieMutation(
            ProtocolConstants.ConsistencyLevel.LOCAL_QUORUM,
            TrieMutation.FLAG_HAS_CLIENT_TIMESTAMP | TrieMutation.FLAG_LOGGED_BATCH,
            123456789L,
            -1L,
            0,
            Collections.singletonList(
                new TrieMutation.Entry(
                    new byte[] {1, 2, 3, 4},
                    0x1122334455667788L,
                    UUID.randomUUID(),
                    new byte[] {9, 8, 7, 6, 5})));
    ByteBuf buf =
        codec.encode(
            Frame.forRequest(ProtocolConstants.Version.V5, 1, false, Frame.NO_PAYLOAD, mut));
    try {
      TrieMutation.Codec mutCodec = new TrieMutation.Codec(ProtocolConstants.Version.V5);
      // Skip 9-byte V5 header (1 version + 1 flags + 2 stream + 1 opcode + 4 bodyLen)
      buf.skipBytes(9);
      TrieMutation decoded = (TrieMutation) mutCodec.decode(buf, prim);
      assertThat(buf.readableBytes()).isZero();
      assertThat(decoded.consistencyLevel).isEqualTo(mut.consistencyLevel);
      assertThat(decoded.defaultTimestamp).isEqualTo(mut.defaultTimestamp);
      assertThat(decoded.entries).hasSize(1);
      assertThat(decoded.entries.get(0).triePartitionUpdateBytes).containsExactly(9, 8, 7, 6, 5);
    } finally {
      buf.release();
    }

    // 2. TriePrepared with flag 0x10 round-trip
    TrieWriteTemplate tpl =
        new TrieWriteTemplate(
            TrieWriteTemplate.TEMPLATE_VERSION_1,
            UUID.randomUUID(),
            0xABCDEF0123456789L,
            TrieWriteTemplate.KIND_INSERT,
            60,
            TrieLayoutDescriptor.PARTITIONER_MURMUR3,
            -1,
            2,
            Collections.singletonList(RawType.PRIMITIVES.get(ProtocolConstants.DataType.INT)),
            new int[] {0},
            Collections.singletonList(
                new TrieLayoutDescriptor.ClusteringComponent(
                    RawType.PRIMITIVES.get(ProtocolConstants.DataType.VARCHAR), true)),
            new int[] {1},
            Collections.singletonList(
                new TrieWriteTemplate.ColumnBinding(
                    "v",
                    false,
                    0,
                    2,
                    TrieLayoutDescriptor.COMPLEX_NONE,
                    null,
                    RawType.PRIMITIVES.get(ProtocolConstants.DataType.INT),
                    false)));
    RowsMetadata varMeta =
        new RowsMetadata(
            ProtocolConstants.RowsFlag.GLOBAL_TABLES_SPEC
                | TriePrepared.FLAG_HAS_TRIE_WRITE_TEMPLATE,
            Collections.singletonList(
                new ColumnSpec(
                    "ks", "t", "pk", 0, RawType.PRIMITIVES.get(ProtocolConstants.DataType.INT))),
            1,
            null,
            new int[] {0},
            null);
    RowsMetadata resMeta = new RowsMetadata(Collections.emptyList(), null, null, null);
    TriePrepared prep =
        new TriePrepared(new byte[] {1, 2}, new byte[] {3, 4}, varMeta, resMeta, tpl);
    TriePrepared.SubCodec prepCodec = new TriePrepared.SubCodec(ProtocolConstants.Version.V5);
    int expectedSize = prepCodec.encodedSize(prep);
    ByteBuf prepBuf = prim.allocate(expectedSize);
    try {
      prepCodec.encode(prepBuf, prep, prim);
      assertThat(prepBuf.readableBytes()).isEqualTo(expectedSize);
      TriePrepared decoded = (TriePrepared) prepCodec.decode(prepBuf, prim);
      assertThat(prepBuf.readableBytes()).isZero();
      assertThat(decoded.trieWriteTemplate).isEqualTo(tpl);
    } finally {
      prepBuf.release();
    }
  }

  @Test
  public void shouldRoundTripOnDiskTrieWriterAndCursorForwardAndReverseAndBitmap() {
    // 32 entries triggers BITMAP node (> 25 sparse limit), plus multi-byte CHAIN and PREFIX!
    List<OnDiskTrieImmediateWriter.Entry> entries = new ArrayList<>();
    entries.add(
        new OnDiskTrieImmediateWriter.Entry(new byte[0], new byte[] {6})); // root PARTITION_MARKER
    for (int i = 0; i < 32; i++) {
      byte[] key = new byte[] {(byte) (0x20 + i), 0x11, 0x22};
      byte[] val = new byte[] {(byte) 9, (byte) i};
      entries.add(new OnDiskTrieImmediateWriter.Entry(key, val));
    }
    byte[] bytes = OnDiskTrieImmediateWriter.writeDeletionAware(entries, Collections.emptyList());

    // Forward walk
    OnDiskTrieCursor fwd = new OnDiskTrieCursor(bytes, bytes.length, false);
    List<Integer> fwdSeen = new ArrayList<>();
    while (fwd.nextPayload()) {
      if (fwd.pathLength() == 3) {
        fwdSeen.add(fwd.backingBuffer()[fwd.payloadStart() + 1] & 0xFF);
      }
    }
    assertThat(fwdSeen).hasSize(32);
    for (int i = 0; i < 32; i++) {
      assertThat(fwdSeen.get(i)).isEqualTo(i);
    }

    // Reverse walk
    OnDiskTrieCursor rev = new OnDiskTrieCursor(bytes, bytes.length, true);
    List<Integer> revSeen = new ArrayList<>();
    while (rev.nextPayload()) {
      if (rev.pathLength() == 3) {
        revSeen.add(rev.backingBuffer()[rev.payloadStart() + 1] & 0xFF);
      }
    }
    assertThat(revSeen).hasSize(32);
    for (int i = 0; i < 32; i++) {
      assertThat(revSeen.get(i)).isEqualTo(31 - i);
    }
  }

  @Test
  public void shouldIterateReversedSinglePartitionTrieRowsWithStaticRowAndImmutableRetention() {
    RawType intType = RawType.PRIMITIVES.get(ProtocolConstants.DataType.INT);
    RawType textType = RawType.PRIMITIVES.get(ProtocolConstants.DataType.VARCHAR);

    TrieLayoutDescriptor layout =
        new TrieLayoutDescriptor(
            TrieLayoutDescriptor.LAYOUT_VERSION_1,
            TrieLayoutDescriptor.PARTITIONER_MURMUR3,
            Collections.singletonList(intType),
            Collections.singletonList(new TrieLayoutDescriptor.ClusteringComponent(intType, false)),
            Arrays.asList(
                new TrieLayoutDescriptor.ProjectionSlot(
                    TrieLayoutDescriptor.SOURCE_PK_COMP,
                    0,
                    TrieLayoutDescriptor.COMPLEX_NONE,
                    null),
                new TrieLayoutDescriptor.ProjectionSlot(
                    TrieLayoutDescriptor.SOURCE_CK_COMP,
                    0,
                    TrieLayoutDescriptor.COMPLEX_NONE,
                    null),
                new TrieLayoutDescriptor.ProjectionSlot(
                    TrieLayoutDescriptor.SOURCE_STATIC_SIMPLE,
                    0,
                    TrieLayoutDescriptor.COMPLEX_NONE,
                    null),
                new TrieLayoutDescriptor.ProjectionSlot(
                    TrieLayoutDescriptor.SOURCE_REGULAR_SIMPLE,
                    0,
                    TrieLayoutDescriptor.COMPLEX_NONE,
                    null)));

    // Build live trie: static row (0x18 -> col 0 = "st") + two regular rows (ck=1 -> v=100, ck=2 ->
    // v=200)
    List<OnDiskTrieImmediateWriter.Entry> live = new ArrayList<>();
    live.add(new OnDiskTrieImmediateWriter.Entry(new byte[0], new byte[] {6}));
    byte[] staticPrefix = new byte[] {(byte) ByteComparableCodec.EXCLUDED};
    live.add(new OnDiskTrieImmediateWriter.Entry(staticPrefix, new byte[] {8}));
    live.add(
        new OnDiskTrieImmediateWriter.Entry(
            concat(staticPrefix, ByteComparableCodec.encodeUnsignedVarInt(0)),
            cellPayload("st".getBytes(StandardCharsets.UTF_8))));

    for (int ck = 1; ck <= 2; ck++) {
      byte[] ckKey =
          ByteComparableCodec.encodeClustering(
              layout.clusteringComponents,
              Collections.singletonList(ByteBuffer.allocate(4).putInt(0, ck)));
      live.add(new OnDiskTrieImmediateWriter.Entry(ckKey, new byte[] {8}));
      byte[] valBytes = ByteBuffer.allocate(4).putInt(0, ck * 100).array();
      live.add(
          new OnDiskTrieImmediateWriter.Entry(
              concat(ckKey, ByteComparableCodec.encodeUnsignedVarInt(0)), cellPayload(valBytes)));
    }
    byte[] trieBytes = OnDiskTrieImmediateWriter.writeDeletionAware(live, Collections.emptyList());

    TrieRows.Segment seg =
        new TrieRows.Segment(
            (byte)
                (TrieRows.SEGMENT_FLAG_SINGLE_PARTITION
                    | TrieRows.SEGMENT_FLAG_REVERSED
                    | TrieRows.SEGMENT_FLAG_HAS_STATIC_ROW),
            2,
            ByteBuffer.allocate(4).putInt(0, 7),
            VIntCoding.EncodingStats.NO_STATS,
            new int[] {0},
            new int[] {0},
            new int[] {0},
            new int[] {0},
            trieBytes.length,
            trieBytes);

    RowsMetadata rowsMeta =
        new RowsMetadata(
            Arrays.asList(
                new ColumnSpec("ks", "t", "pk", 0, intType),
                new ColumnSpec("ks", "t", "ck", 1, intType),
                new ColumnSpec("ks", "t", "s", 2, textType),
                new ColumnSpec("ks", "t", "v", 3, intType)),
            null,
            null,
            null);
    TrieRows trieRows = new TrieRows(rowsMeta, layout, Collections.singletonList(seg));

    ColumnDefinitions defs =
        DefaultColumnDefinitions.valueOf(
            Arrays.asList(
                new DefaultColumnDefinition(rowsMeta.columnSpecs.get(0), null),
                new DefaultColumnDefinition(rowsMeta.columnSpecs.get(1), null),
                new DefaultColumnDefinition(rowsMeta.columnSpecs.get(2), null),
                new DefaultColumnDefinition(rowsMeta.columnSpecs.get(3), null)));

    CountingIterator<Row> it = trieRows.rowIterator(defs, null);
    assertThat(it.remaining()).isEqualTo(2);
    Row row1 = it.next();
    Row row2 = it.next();
    assertThat(it.hasNext()).isFalse();

    // Verify reversed order AND that row1 stayed intact after reading row2!
    assertThat(row1.getBytesUnsafe(0).getInt(0)).isEqualTo(7);
    assertThat(row1.getBytesUnsafe(1).getInt(0)).isEqualTo(2);
    assertThat(StandardCharsets.UTF_8.decode(row1.getBytesUnsafe(2)).toString()).isEqualTo("st");
    assertThat(row1.getBytesUnsafe(3).getInt(0)).isEqualTo(200);

    assertThat(row2.getBytesUnsafe(0).getInt(0)).isEqualTo(7);
    assertThat(row2.getBytesUnsafe(1).getInt(0)).isEqualTo(1);
    assertThat(StandardCharsets.UTF_8.decode(row2.getBytesUnsafe(2)).toString()).isEqualTo("st");
    assertThat(row2.getBytesUnsafe(3).getInt(0)).isEqualTo(100);
  }

  @Test
  public void shouldEncodeTrieMutationForInsertDeleteAndBatchWithFallbacks() {
    RawType intType = RawType.PRIMITIVES.get(ProtocolConstants.DataType.INT);
    RawType textType = RawType.PRIMITIVES.get(ProtocolConstants.DataType.VARCHAR);
    UUID tableId = UUID.randomUUID();

    ColumnDefinitions varDefs =
        DefaultColumnDefinitions.valueOf(
            Arrays.asList(
                new DefaultColumnDefinition(new ColumnSpec("ks", "t", "pk", 0, intType), null),
                new DefaultColumnDefinition(new ColumnSpec("ks", "t", "ck", 1, intType), null),
                new DefaultColumnDefinition(new ColumnSpec("ks", "t", "v", 2, textType), null)));

    DefaultPreparedStatement ps =
        new DefaultPreparedStatement(
            ByteBuffer.wrap(new byte[] {1, 2, 3, 4}),
            "INSERT INTO ks.t (pk, ck, v) VALUES (?, ?, ?)",
            varDefs,
            Collections.singletonList(0),
            ByteBuffer.allocate(0),
            EmptyColumnDefinitions.INSTANCE,
            null,
            Collections.emptyMap(),
            null,
            null,
            null,
            null,
            null,
            Collections.emptyMap(),
            null,
            null,
            null,
            5000,
            null,
            null,
            false,
            CodecRegistry.DEFAULT,
            DefaultProtocolVersion.V5);

    TrieWriteTemplate tpl =
        new TrieWriteTemplate(
            TrieWriteTemplate.TEMPLATE_VERSION_1,
            tableId,
            0x1234567890ABCDEFL,
            TrieWriteTemplate.KIND_INSERT,
            0,
            TrieLayoutDescriptor.PARTITIONER_MURMUR3,
            -1,
            -1,
            Collections.singletonList(intType),
            new int[] {0},
            Collections.singletonList(new TrieLayoutDescriptor.ClusteringComponent(intType, false)),
            new int[] {1},
            Collections.singletonList(
                new TrieWriteTemplate.ColumnBinding(
                    "v", false, 0, 2, TrieLayoutDescriptor.COMPLEX_NONE, null, textType, false)));
    ps.setTrieWriteTemplate(tpl);

    BoundStatement b1 = ps.bind(10, 1, "hello");
    BoundStatement b2 = ps.bind(20, 2, "world");
    BoundStatement bDup = ps.bind(10, 3, "same_pk");

    // 1. Single BoundStatement encodes to 1-entry TrieMutation.
    TrieMutation single =
        TrieMutationEncoder.tryEncode(
            b1,
            ProtocolConstants.ConsistencyLevel.LOCAL_QUORUM,
            ProtocolConstants.ConsistencyLevel.SERIAL,
            1_700_000_000_000_000L,
            1_700_000_000);
    assertThat(single).isNotNull();
    assertThat(single.entries).hasSize(1);
    assertThat(single.hasClientTimestamp()).isTrue();
    assertThat(single.hasClientNowInSec()).isTrue();
    assertThat(single.entries.get(0).triePartitionUpdateBytes.length).isGreaterThan(10);

    // 2. Explicit serial consistency falls back to null (standard EXECUTE).
    BoundStatement lwt = b1.setSerialConsistencyLevel(DefaultConsistencyLevel.LOCAL_SERIAL);
    assertThat(
            TrieMutationEncoder.tryEncode(
                lwt,
                ProtocolConstants.ConsistencyLevel.LOCAL_QUORUM,
                ProtocolConstants.ConsistencyLevel.LOCAL_SERIAL,
                1_700_000_000_000_000L,
                1_700_000_000))
        .isNull();

    // 3. Multi-partition LOGGED batch encodes to 2-entry TrieMutation with LOGGED_BATCH flag.
    BatchStatement goodBatch = BatchStatement.newInstance(BatchType.LOGGED, b1, b2);
    TrieMutation batchMut =
        TrieMutationEncoder.tryEncode(
            goodBatch,
            ProtocolConstants.ConsistencyLevel.LOCAL_QUORUM,
            ProtocolConstants.ConsistencyLevel.SERIAL,
            1_700_000_000_000_000L,
            1_700_000_000);
    assertThat(batchMut).isNotNull();
    assertThat(batchMut.flags & TrieMutation.FLAG_LOGGED_BATCH).isNotZero();
    assertThat(batchMut.entries).hasSize(2);

    // 4. Duplicate (tableId, pk) in batch falls back cleanly to null (standard BATCH).
    BatchStatement dupBatch = BatchStatement.newInstance(BatchType.LOGGED, b1, bDup);
    assertThat(
            TrieMutationEncoder.tryEncode(
                dupBatch,
                ProtocolConstants.ConsistencyLevel.LOCAL_QUORUM,
                ProtocolConstants.ConsistencyLevel.SERIAL,
                1_700_000_000_000_000L,
                1_700_000_000))
        .isNull();

    // 5. Cleared template (after UNPREPARED schema change) falls back cleanly to null.
    ps.setTrieWriteTemplate(null);
    assertThat(
            TrieMutationEncoder.tryEncode(
                b1,
                ProtocolConstants.ConsistencyLevel.LOCAL_QUORUM,
                ProtocolConstants.ConsistencyLevel.SERIAL,
                1_700_000_000_000_000L,
                1_700_000_000))
        .isNull();
  }

  @Test
  public void
      should_preserve_ascending_list_order_on_reversed_trie_rows_and_return_readonly_slices() {
    RawType intType = RawType.PRIMITIVES.get(ProtocolConstants.DataType.INT);
    RawType textType = RawType.PRIMITIVES.get(ProtocolConstants.DataType.VARCHAR);
    RawType listType = new RawType.RawList(textType);

    TrieLayoutDescriptor layout =
        new TrieLayoutDescriptor(
            TrieLayoutDescriptor.LAYOUT_VERSION_1,
            TrieLayoutDescriptor.PARTITIONER_MURMUR3,
            Collections.singletonList(intType),
            Collections.singletonList(new TrieLayoutDescriptor.ClusteringComponent(intType, false)),
            Arrays.asList(
                new TrieLayoutDescriptor.ProjectionSlot(
                    TrieLayoutDescriptor.SOURCE_PK_COMP,
                    0,
                    TrieLayoutDescriptor.COMPLEX_NONE,
                    null),
                new TrieLayoutDescriptor.ProjectionSlot(
                    TrieLayoutDescriptor.SOURCE_CK_COMP,
                    0,
                    TrieLayoutDescriptor.COMPLEX_NONE,
                    null),
                new TrieLayoutDescriptor.ProjectionSlot(
                    TrieLayoutDescriptor.SOURCE_REGULAR_COMPLEX,
                    0,
                    TrieLayoutDescriptor.COMPLEX_LIST,
                    intType)));

    byte[] ck1 =
        ByteComparableCodec.encodeClustering(
            layout.clusteringComponents,
            Collections.singletonList(ByteBuffer.allocate(4).putInt(0, 1)));
    byte[] col0 = ByteComparableCodec.encodeUnsignedVarInt(0);
    byte[] p1 = ByteComparableCodec.encodeCellPath(intType, ByteBuffer.allocate(4).putInt(0, 1));
    byte[] p2 = ByteComparableCodec.encodeCellPath(intType, ByteBuffer.allocate(4).putInt(0, 2));
    byte[] p3 = ByteComparableCodec.encodeCellPath(intType, ByteBuffer.allocate(4).putInt(0, 3));

    List<OnDiskTrieImmediateWriter.Entry> entries =
        Arrays.asList(
            new OnDiskTrieImmediateWriter.Entry(new byte[0], new byte[] {6}),
            new OnDiskTrieImmediateWriter.Entry(ck1, new byte[] {8}),
            new OnDiskTrieImmediateWriter.Entry(concat(ck1, col0), new byte[] {5}),
            new OnDiskTrieImmediateWriter.Entry(
                concat(concat(ck1, col0), p1), cellPayload("a".getBytes(StandardCharsets.UTF_8))),
            new OnDiskTrieImmediateWriter.Entry(
                concat(concat(ck1, col0), p2), cellPayload("b".getBytes(StandardCharsets.UTF_8))),
            new OnDiskTrieImmediateWriter.Entry(
                concat(concat(ck1, col0), p3), cellPayload("c".getBytes(StandardCharsets.UTF_8))));
    byte[] trieBytes = OnDiskTrieImmediateWriter.writeDeletionAware(entries, null);

    TrieRows.Segment seg =
        new TrieRows.Segment(
            (byte) (TrieRows.SEGMENT_FLAG_SINGLE_PARTITION | TrieRows.SEGMENT_FLAG_REVERSED),
            1,
            ByteBuffer.allocate(4).putInt(0, 7),
            new VIntCoding.EncodingStats(100L, 1_442_880_000L, 0),
            new int[0],
            new int[0],
            new int[] {0},
            new int[] {0},
            trieBytes.length,
            trieBytes);

    RowsMetadata rowsMeta =
        new RowsMetadata(
            Arrays.asList(
                new ColumnSpec("ks", "t", "pk", 0, intType),
                new ColumnSpec("ks", "t", "ck", 1, intType),
                new ColumnSpec("ks", "t", "l", 2, listType)),
            null,
            null,
            null);
    TrieRows trieRows = new TrieRows(rowsMeta, layout, Collections.singletonList(seg));
    ColumnDefinitions defs =
        DefaultColumnDefinitions.valueOf(
            Arrays.asList(
                new DefaultColumnDefinition(rowsMeta.columnSpecs.get(0), null),
                new DefaultColumnDefinition(rowsMeta.columnSpecs.get(1), null),
                new DefaultColumnDefinition(rowsMeta.columnSpecs.get(2), null)));

    CountingIterator<Row> it = trieRows.rowIterator(defs, null);
    Row row = it.next();
    assertThat(it.hasNext()).isFalse();
    assertThat(row.getBytesUnsafe(0).isReadOnly()).isTrue();
    ByteBuffer listBuf = row.getBytesUnsafe(2);
    assertThat(listBuf.isReadOnly()).isTrue();
    assertThat(listBuf.getInt()).isEqualTo(3);
    byte[] e1 = new byte[listBuf.getInt()];
    listBuf.get(e1);
    byte[] e2 = new byte[listBuf.getInt()];
    listBuf.get(e2);
    byte[] e3 = new byte[listBuf.getInt()];
    listBuf.get(e3);
    assertThat(new String(e1, StandardCharsets.UTF_8)).isEqualTo("a");
    assertThat(new String(e2, StandardCharsets.UTF_8)).isEqualTo("b");
    assertThat(new String(e3, StandardCharsets.UTF_8)).isEqualTo("c");
  }

  @Test
  public void should_write_and_read_deep_20kb_key_iteratively_without_stack_overflow() {
    byte[] deepKey = new byte[20_000];
    for (int i = 0; i < deepKey.length; i++) {
      deepKey[i] = (byte) ((i * 31) & 0xFF);
    }
    byte[] payload = new byte[] {1, 2, 3, 4};
    byte[] trieBytes =
        OnDiskTrieImmediateWriter.writeDeletionAware(
            Collections.singletonList(new OnDiskTrieImmediateWriter.Entry(deepKey, payload)), null);
    OnDiskTrieCursor cursor = new OnDiskTrieCursor(trieBytes, trieBytes.length, false);
    assertThat(cursor.nextPayload()).isTrue();
    assertThat(cursor.pathLength()).isEqualTo(deepKey.length);
    assertThat(Arrays.copyOf(cursor.pathBytes(), cursor.pathLength())).isEqualTo(deepKey);
    assertThat(
            Arrays.copyOfRange(
                cursor.backingBuffer(),
                cursor.payloadStart(),
                cursor.payloadStart() + cursor.payloadLength()))
        .isEqualTo(payload);
    assertThat(cursor.nextPayload()).isFalse();
  }

  @Test
  public void should_treat_null_ttl_as_zero_and_null_complex_overwrite_at_ts_minus_one() {
    RawType intType = RawType.PRIMITIVES.get(ProtocolConstants.DataType.INT);
    RawType textType = RawType.PRIMITIVES.get(ProtocolConstants.DataType.VARCHAR);
    RawType mapType = new RawType.RawMap(textType, intType);
    UUID tableId = UUID.randomUUID();

    ColumnDefinitions varDefs =
        DefaultColumnDefinitions.valueOf(
            Arrays.asList(
                new DefaultColumnDefinition(new ColumnSpec("ks", "t", "pk", 0, intType), null),
                new DefaultColumnDefinition(new ColumnSpec("ks", "t", "m", 1, mapType), null),
                new DefaultColumnDefinition(new ColumnSpec("ks", "t", "[ttl]", 2, intType), null)));

    DefaultPreparedStatement ps =
        new DefaultPreparedStatement(
            ByteBuffer.wrap(new byte[] {9, 8, 7, 6}),
            "INSERT INTO ks.t (pk, m) VALUES (?, ?) USING TTL ?",
            varDefs,
            Collections.singletonList(0),
            ByteBuffer.allocate(0),
            EmptyColumnDefinitions.INSTANCE,
            null,
            Collections.emptyMap(),
            null,
            null,
            null,
            null,
            null,
            Collections.emptyMap(),
            null,
            null,
            null,
            5000,
            null,
            null,
            false,
            CodecRegistry.DEFAULT,
            DefaultProtocolVersion.V5);

    TrieWriteTemplate tpl =
        new TrieWriteTemplate(
            TrieWriteTemplate.TEMPLATE_VERSION_1,
            tableId,
            0x2222L,
            TrieWriteTemplate.KIND_INSERT,
            600, // non-zero default_time_to_live
            TrieLayoutDescriptor.PARTITIONER_MURMUR3,
            -1,
            2,
            Collections.singletonList(intType),
            new int[] {0},
            Collections.emptyList(),
            new int[0],
            Collections.singletonList(
                new TrieWriteTemplate.ColumnBinding(
                    "m", false, 0, 1, TrieLayoutDescriptor.COMPLEX_MAP, textType, mapType, false)));
    ps.setTrieWriteTemplate(tpl);

    long ts = 1_700_000_000_000_000L;
    int nowInSec = 1_700_000_000;
    // Bind m = null and ttl = null: TTL must become 0 (not 600), and minTimestamp must be ts - 1.
    BoundStatement nullTtlAndMap = ps.boundStatementBuilder(1, null, null).build();
    TrieMutation mut =
        TrieMutationEncoder.tryEncode(
            nullTtlAndMap,
            ProtocolConstants.ConsistencyLevel.ONE,
            ProtocolConstants.ConsistencyLevel.SERIAL,
            ts,
            nowInSec);
    assertThat(mut).isNotNull();
    byte[] payload = mut.entries.get(0).triePartitionUpdateBytes;
    VIntCoding.ByteCursor bc = new VIntCoding.ByteCursor(payload, 0, payload.length);
    int pkLen = (int) bc.readUnsignedVInt();
    bc.pos += pkLen;
    bc.readUnsignedByte(); // flags
    bc.readUnsignedVInt(); // rows
    bc.readUnsignedVInt(); // tombstones
    bc.readUnsignedVInt(); // dataSize
    long minTs = VIntCoding.TIMESTAMP_EPOCH + bc.readUnsignedVInt();
    bc.readUnsignedVInt(); // minLdt delta
    int minTtl = (int) bc.readUnsignedVInt();
    assertThat(minTs).isEqualTo(ts - 1L);
    assertThat(minTtl).isEqualTo(0);
  }

  @Test
  public void should_reject_malformed_trie_cursor_root_and_truncated_prefix() {
    byte[] buf = new byte[] {(byte) 0xF0}; // PREFIX with neither descent nor ascent
    assertThatThrownBy(() -> new OnDiskTrieCursor(buf, buf.length, false))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> new OnDiskTrieCursor(buf, 99, false))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> OnDiskTrieCursor.openChild(new byte[0], 1, 0, false))
        .isInstanceOf(IllegalArgumentException.class);
    // Chained PREFIX nodes (two PREFIX_HAS_DESCENT | PREFIX_HAS_CHILD stacked)
    byte[] chainedPrefix = new byte[] {0x00, 0x00, (byte) 0xF5, 0x00, (byte) 0xF5};
    assertThatThrownBy(() -> new OnDiskTrieCursor(chainedPrefix, chainedPrefix.length, false))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  public void should_handle_empty_map_with_ttl_all_unset_update_and_malformed_complex_fallback() {
    RawType intType = RawType.PRIMITIVES.get(ProtocolConstants.DataType.INT);
    RawType textType = RawType.PRIMITIVES.get(ProtocolConstants.DataType.VARCHAR);
    RawType mapType = new RawType.RawMap(textType, intType);
    UUID tableId = UUID.randomUUID();

    ColumnDefinitions varDefs =
        DefaultColumnDefinitions.valueOf(
            Arrays.asList(
                new DefaultColumnDefinition(new ColumnSpec("ks", "t", "pk", 0, intType), null),
                new DefaultColumnDefinition(new ColumnSpec("ks", "t", "m", 1, mapType), null),
                new DefaultColumnDefinition(new ColumnSpec("ks", "t", "ttl", 2, intType), null)));
    DefaultPreparedStatement ps =
        new DefaultPreparedStatement(
            ByteBuffer.wrap(new byte[] {9, 9, 9, 9}),
            "UPDATE t USING TTL ? SET m = ? WHERE pk = ?",
            varDefs,
            Collections.singletonList(0),
            ByteBuffer.allocate(0),
            EmptyColumnDefinitions.INSTANCE,
            null,
            Collections.emptyMap(),
            null,
            null,
            null,
            null,
            null,
            Collections.emptyMap(),
            null,
            null,
            null,
            5000,
            null,
            null,
            false,
            CodecRegistry.DEFAULT,
            DefaultProtocolVersion.V5);
    TrieWriteTemplate tpl =
        new TrieWriteTemplate(
            TrieWriteTemplate.TEMPLATE_VERSION_1,
            tableId,
            0x3333L,
            TrieWriteTemplate.KIND_UPDATE,
            0,
            TrieLayoutDescriptor.PARTITIONER_MURMUR3,
            -1,
            2,
            Collections.singletonList(intType),
            new int[] {0},
            Collections.emptyList(),
            new int[0],
            Collections.singletonList(
                new TrieWriteTemplate.ColumnBinding(
                    "m", false, 0, 1, TrieLayoutDescriptor.COMPLEX_MAP, textType, mapType, false)));
    ps.setTrieWriteTemplate(tpl);

    long ts = 1_700_000_000_000_000L;
    int nowInSec = 1_700_000_000;

    // 1. Empty map with TTL 60 -> no expiring cells written -> minTtl MUST be 0 (not 60).
    BoundStatement emptyMapTtl =
        ps.boundStatementBuilder()
            .setInt(0, 1)
            .setBytesUnsafe(1, ByteBuffer.allocate(4)) // 0-entry map (4-byte count 0)
            .setInt(2, 60)
            .build();
    TrieMutation mut =
        TrieMutationEncoder.tryEncode(
            emptyMapTtl,
            ProtocolConstants.ConsistencyLevel.ONE,
            ProtocolConstants.ConsistencyLevel.SERIAL,
            ts,
            nowInSec);
    assertThat(mut).isNotNull();
    byte[] payload = mut.entries.get(0).triePartitionUpdateBytes;
    VIntCoding.ByteCursor bc = new VIntCoding.ByteCursor(payload, 0, payload.length);
    int pkLen = (int) bc.readUnsignedVInt();
    bc.pos += pkLen;
    bc.readUnsignedByte(); // flags
    bc.readUnsignedVInt(); // rows
    bc.readUnsignedVInt(); // tombstones
    bc.readUnsignedVInt(); // dataSize
    bc.readUnsignedVInt(); // minTs delta
    bc.readUnsignedVInt(); // minLdt delta
    assertThat((int) bc.readUnsignedVInt()).isEqualTo(0);

    // 2. All-UNSET UPDATE -> falls back (returns null).
    BoundStatement allUnset = ps.boundStatementBuilder().setInt(0, 1).build();
    assertThat(
            TrieMutationEncoder.tryEncode(
                allUnset,
                ProtocolConstants.ConsistencyLevel.ONE,
                ProtocolConstants.ConsistencyLevel.SERIAL,
                ts,
                nowInSec))
        .isNull();

    // 3. Malformed 0-byte map buffer -> falls back (returns null) instead of deleting map.
    BoundStatement malformedMap =
        ps.boundStatementBuilder().setInt(0, 1).setBytesUnsafe(1, ByteBuffer.allocate(0)).build();
    assertThat(
            TrieMutationEncoder.tryEncode(
                malformedMap,
                ProtocolConstants.ConsistencyLevel.ONE,
                ProtocolConstants.ConsistencyLevel.SERIAL,
                ts,
                nowInSec))
        .isNull();
  }

  @Test
  public void should_reject_empty_trie_bytes_with_nonzero_segment_row_count() {
    RawType intType = RawType.PRIMITIVES.get(ProtocolConstants.DataType.INT);
    TrieLayoutDescriptor layout =
        new TrieLayoutDescriptor(
            TrieLayoutDescriptor.LAYOUT_VERSION_1,
            TrieLayoutDescriptor.PARTITIONER_MURMUR3,
            Collections.singletonList(intType),
            Collections.emptyList(),
            Collections.singletonList(
                new TrieLayoutDescriptor.ProjectionSlot(
                    TrieLayoutDescriptor.SOURCE_PK_COMP,
                    0,
                    TrieLayoutDescriptor.COMPLEX_NONE,
                    null)));
    TrieRows.Segment badSeg =
        new TrieRows.Segment(
            TrieRows.SEGMENT_FLAG_SINGLE_PARTITION,
            1,
            ByteBuffer.allocate(4).putInt(0, 1),
            new VIntCoding.EncodingStats(100L, 1_442_880_000L, 0),
            new int[0],
            new int[0],
            new int[0],
            new int[0],
            0L,
            new byte[0]);
    RowsMetadata meta =
        new RowsMetadata(
            Collections.singletonList(new ColumnSpec("ks", "t", "pk", 0, intType)),
            null,
            null,
            null);
    ColumnDefinitions defs =
        DefaultColumnDefinitions.valueOf(
            Collections.singletonList(new DefaultColumnDefinition(meta.columnSpecs.get(0), null)));
    TrieRows trieRows = new TrieRows(meta, layout, Collections.singletonList(badSeg));
    assertThatThrownBy(() -> trieRows.rowIterator(defs, null).hasNext())
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("row count mismatch");
  }

  @Test
  public void should_reject_invalid_uuid_width_and_malformed_varint_decimal() {
    RawType uuidType = RawType.PRIMITIVES.get(ProtocolConstants.DataType.UUID);
    RawType varintType = RawType.PRIMITIVES.get(ProtocolConstants.DataType.VARINT);
    RawType decimalType = RawType.PRIMITIVES.get(ProtocolConstants.DataType.DECIMAL);
    assertThatThrownBy(() -> ByteComparableCodec.encodeType(uuidType, ByteBuffer.allocate(17)))
        .isInstanceOf(IllegalArgumentException.class);
    byte[] badVarint =
        new byte[] {
          (byte) 0xFF,
          (byte) 0xFF,
          (byte) 0xFF,
          (byte) 0xFF,
          (byte) 0xFF,
          (byte) 0xFF,
          (byte) 0xFF,
          (byte) 0xFF,
          (byte) 0xFF,
          (byte) 0xF0
        };
    assertThatThrownBy(() -> ByteComparableCodec.decodeType(varintType, badVarint))
        .isInstanceOf(IllegalArgumentException.class);
    byte[] badDec =
        new byte[] {(byte) 0xC4, 0x7F, (byte) 0xFF, (byte) 0xFF, (byte) 0xFF, (byte) 0x81, 0x00};
    assertThatThrownBy(() -> ByteComparableCodec.decodeType(decimalType, badDec))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  public void should_round_trip_and_emit_rows_in_row_order_with_vector_column() {
    int dims = 1536;
    int[] pksInScoreOrder = {4, 2, 5, 1, 3};
    TrieRows decoded = roundTrip(annTopKRows(dims, pksInScoreOrder));

    assertThat(decoded.segments).hasSize(1);
    assertThat(decoded.segments.get(0).hasRowOrder()).isTrue();
    CountingIterator<Row> it = decoded.rowIterator(annTopKDefinitions(dims), null);
    assertThat(it.remaining()).isEqualTo(pksInScoreOrder.length);
    List<Row> rows = new ArrayList<>();
    it.forEachRemaining(rows::add);
    assertThat(rows).hasSize(pksInScoreOrder.length);

    TypeCodec<CqlVector<Float>> vectorCodec = TypeCodecs.vectorOf(dims, TypeCodecs.FLOAT);
    for (int i = 0; i < pksInScoreOrder.length; i++) {
      int pk = pksInScoreOrder[i];
      Row row = rows.get(i);
      assertThat(row.getBytesUnsafe(0).getInt(0)).isEqualTo(pk);
      assertThat(StandardCharsets.UTF_8.decode(row.getBytesUnsafe(1)).toString())
          .isEqualTo("title-" + pk);
      assertThat(row.getBytesUnsafe(2)).isEqualTo(ByteBuffer.wrap(vectorBytes(dims, pk)));
      CqlVector<Float> vector =
          vectorCodec.decode(row.getBytesUnsafe(2), DefaultProtocolVersion.V5);
      assertThat(vector.size()).isEqualTo(dims);
      assertThat(vector.get(0)).isEqualTo(pk * 10_000f);
      assertThat(vector.get(dims - 1)).isEqualTo(pk * 10_000f + dims - 1);
    }
  }

  @Test
  public void should_reject_invalid_row_order() {
    TrieRows valid = annTopKRows(4, new int[] {3, 1, 2});
    byte[] encoded = encode(valid);
    int n = 3;

    byte[] duplicate = encoded.clone();
    duplicate[encoded.length - 1] = duplicate[encoded.length - 2];
    assertThatThrownBy(() -> decode(duplicate))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("Duplicate rowOrder index");

    byte[] outOfRange = encoded.clone();
    outOfRange[encoded.length - 1] = (byte) n;
    assertThatThrownBy(() -> decode(outOfRange))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("Out-of-range rowOrder index");

    byte[] truncated = Arrays.copyOf(encoded, encoded.length - 2);
    assertThatThrownBy(() -> decode(truncated))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("Truncated rowOrder");

    int flagsOffset = segmentFlagsOffset(valid);
    byte[] unknownFlag = encoded.clone();
    unknownFlag[flagsOffset] |= 0x10;
    assertThatThrownBy(() -> decode(unknownFlag))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("Unknown TRIE_ROWS segment flags");
  }

  @Test
  public void should_reject_row_order_on_multi_segment_rows() {
    TrieRows single = annTopKRows(4, new int[] {2, 1});
    TrieRows.Segment seg = single.segments.get(0);
    TrieRows.Segment plain =
        new TrieRows.Segment(
            (byte) 0,
            seg.segmentRowCount,
            null,
            seg.encodingStats,
            seg.staticTrieColIds,
            seg.staticLayoutColIds,
            seg.regularTrieColIds,
            seg.regularLayoutColIds,
            seg.liveTrieRootPos,
            seg.liveTrieBytes);

    assertThatThrownBy(() -> new TrieRows(single.metadata, single.layout, Arrays.asList(seg, seg)))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("single-segment");

    TrieRows twoSegments =
        new TrieRows(single.metadata, single.layout, Arrays.asList(plain, plain));
    byte[] encoded = encode(twoSegments);
    encoded[segmentFlagsOffset(twoSegments)] |= TrieRows.SEGMENT_FLAG_HAS_ROW_ORDER;
    assertThatThrownBy(() -> decode(encoded))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("single-segment");
  }

  @Test
  public void should_reject_zero_count_segment_with_rows_and_share_static_collections() {
    RawType intType = RawType.PRIMITIVES.get(ProtocolConstants.DataType.INT);
    RawType textType = RawType.PRIMITIVES.get(ProtocolConstants.DataType.VARCHAR);
    RawType setType = new RawType.RawSet(textType);

    // 1. Zero-count ordered segment whose liveTrieBytes actually contains rows must be rejected.
    TrieRows nonEmpty = annTopKRows(4, new int[] {1, 2});
    TrieRows.Segment realSeg = nonEmpty.segments.get(0);
    TrieRows.Segment zeroDeclared =
        new TrieRows.Segment(
            TrieRows.SEGMENT_FLAG_HAS_ROW_ORDER,
            0,
            null,
            realSeg.encodingStats,
            realSeg.staticTrieColIds,
            realSeg.staticLayoutColIds,
            realSeg.regularTrieColIds,
            realSeg.regularLayoutColIds,
            realSeg.liveTrieRootPos,
            realSeg.liveTrieBytes,
            new int[0]);
    TrieRows badOrdered =
        new TrieRows(nonEmpty.metadata, nonEmpty.layout, Collections.singletonList(zeroDeclared));
    assertThatThrownBy(() -> badOrdered.rowIterator(annTopKDefinitions(4), null).hasNext())
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("more rows than declared");

    // 2. Ordered single-partition segment with a static set caches the assembled buffer across
    // rows.
    TrieLayoutDescriptor layout =
        new TrieLayoutDescriptor(
            TrieLayoutDescriptor.LAYOUT_VERSION_1,
            TrieLayoutDescriptor.PARTITIONER_MURMUR3,
            Collections.singletonList(intType),
            Collections.singletonList(new TrieLayoutDescriptor.ClusteringComponent(intType, false)),
            Arrays.asList(
                new TrieLayoutDescriptor.ProjectionSlot(
                    TrieLayoutDescriptor.SOURCE_PK_COMP,
                    0,
                    TrieLayoutDescriptor.COMPLEX_NONE,
                    null),
                new TrieLayoutDescriptor.ProjectionSlot(
                    TrieLayoutDescriptor.SOURCE_CK_COMP,
                    0,
                    TrieLayoutDescriptor.COMPLEX_NONE,
                    null),
                new TrieLayoutDescriptor.ProjectionSlot(
                    TrieLayoutDescriptor.SOURCE_STATIC_COMPLEX,
                    0,
                    TrieLayoutDescriptor.COMPLEX_SET,
                    textType)));

    List<OnDiskTrieImmediateWriter.Entry> entries = new ArrayList<>();
    entries.add(new OnDiskTrieImmediateWriter.Entry(new byte[0], new byte[] {1}));
    byte[] staticPrefix = new byte[] {(byte) ByteComparableCodec.EXCLUDED};
    entries.add(new OnDiskTrieImmediateWriter.Entry(staticPrefix, new byte[] {8}));
    byte[] staticCol = concat(staticPrefix, ByteComparableCodec.encodeUnsignedVarInt(0));
    entries.add(new OnDiskTrieImmediateWriter.Entry(staticCol, new byte[] {5}));
    byte[] elemPath =
        concat(
            staticCol,
            ByteComparableCodec.encodeCellPath(
                textType, ByteBuffer.wrap("shared-elem".getBytes(StandardCharsets.UTF_8))));
    entries.add(new OnDiskTrieImmediateWriter.Entry(elemPath, cellPayload(new byte[0])));
    for (int ck = 1; ck <= 2; ck++) {
      byte[] ckKey =
          ByteComparableCodec.encodeClustering(
              layout.clusteringComponents,
              Collections.singletonList(ByteBuffer.allocate(4).putInt(0, ck)));
      entries.add(new OnDiskTrieImmediateWriter.Entry(ckKey, new byte[] {4, 0, 0}));
    }
    entries.sort((a, b) -> compareUnsigned(a.key, b.key));
    byte[] trieBytes =
        OnDiskTrieImmediateWriter.writeDeletionAware(entries, Collections.emptyList());

    TrieRows.Segment seg =
        new TrieRows.Segment(
            (byte)
                (TrieRows.SEGMENT_FLAG_SINGLE_PARTITION
                    | TrieRows.SEGMENT_FLAG_HAS_STATIC_ROW
                    | TrieRows.SEGMENT_FLAG_HAS_ROW_ORDER),
            2,
            ByteBuffer.allocate(4).putInt(0, 7),
            new VIntCoding.EncodingStats(1_700_000_000_000_000L, 1_442_880_000L, 0),
            new int[] {0},
            new int[] {0},
            new int[0],
            new int[0],
            trieBytes.length,
            trieBytes,
            new int[] {1, 0});
    RowsMetadata meta =
        new RowsMetadata(
            Arrays.asList(
                new ColumnSpec("ks", "t", "pk", 0, intType),
                new ColumnSpec("ks", "t", "ck", 1, intType),
                new ColumnSpec("ks", "t", "s", 2, setType)),
            null,
            null,
            null);
    ColumnDefinitions defs =
        DefaultColumnDefinitions.valueOf(
            Arrays.asList(
                new DefaultColumnDefinition(meta.columnSpecs.get(0), null),
                new DefaultColumnDefinition(meta.columnSpecs.get(1), null),
                new DefaultColumnDefinition(meta.columnSpecs.get(2), null)));
    TrieRows orderedStatic = new TrieRows(meta, layout, Collections.singletonList(seg));
    List<Row> out = new ArrayList<>();
    orderedStatic.rowIterator(defs, null).forEachRemaining(out::add);
    assertThat(out).hasSize(2);
    assertThat(out.get(0).getBytesUnsafe(1).getInt(0)).isEqualTo(2);
    assertThat(out.get(1).getBytesUnsafe(1).getInt(0)).isEqualTo(1);
    ByteBuffer s0 = out.get(0).getBytesUnsafe(2);
    ByteBuffer s1 = out.get(1).getBytesUnsafe(2);
    assertThat(s0).isEqualTo(s1);
    assertThat(s0).isNotSameAs(s1);
  }

  @Test
  public void should_encode_placeholder_stats_clamp_long_ttl_and_compute_exact_data_size() {
    RawType intType = RawType.PRIMITIVES.get(ProtocolConstants.DataType.INT);
    RawType textType = RawType.PRIMITIVES.get(ProtocolConstants.DataType.VARCHAR);
    UUID tableId = UUID.randomUUID();

    ColumnDefinitions varDefs =
        DefaultColumnDefinitions.valueOf(
            Arrays.asList(
                new DefaultColumnDefinition(new ColumnSpec("ks", "t", "pk", 0, intType), null),
                new DefaultColumnDefinition(new ColumnSpec("ks", "t", "v", 1, textType), null),
                new DefaultColumnDefinition(new ColumnSpec("ks", "t", "ttl", 2, intType), null)));
    DefaultPreparedStatement ps =
        new DefaultPreparedStatement(
            ByteBuffer.wrap(new byte[] {9, 9}),
            "INSERT INTO ks.t (pk, v) VALUES (?, ?) USING TTL ?",
            varDefs,
            Collections.singletonList(0),
            ByteBuffer.allocate(0),
            EmptyColumnDefinitions.INSTANCE,
            null,
            Collections.emptyMap(),
            null,
            null,
            null,
            null,
            null,
            Collections.emptyMap(),
            null,
            null,
            null,
            5000,
            null,
            null,
            false,
            CodecRegistry.DEFAULT,
            DefaultProtocolVersion.V5);
    TrieWriteTemplate tpl =
        new TrieWriteTemplate(
            TrieWriteTemplate.TEMPLATE_VERSION_1,
            tableId,
            0x4444L,
            TrieWriteTemplate.KIND_INSERT,
            0,
            TrieLayoutDescriptor.PARTITIONER_MURMUR3,
            -1,
            2,
            Collections.singletonList(intType),
            new int[] {0},
            Collections.emptyList(),
            new int[0],
            Collections.singletonList(
                new TrieWriteTemplate.ColumnBinding(
                    "v", false, 0, 1, TrieLayoutDescriptor.COMPLEX_NONE, null, textType, false)));
    ps.setTrieWriteTemplate(tpl);

    // 1. Non-expiring INSERT without client timestamp/nowInSec: liveness(8) + cell(20 + 5) = 33.
    BoundStatement noTtl = ps.boundStatementBuilder().setInt(0, 1).setString(1, "hello").build();
    TrieMutation mut =
        TrieMutationEncoder.tryEncode(
            noTtl,
            ProtocolConstants.ConsistencyLevel.ONE,
            ProtocolConstants.ConsistencyLevel.SERIAL,
            com.datastax.oss.driver.api.core.cql.Statement.NO_DEFAULT_TIMESTAMP,
            com.datastax.oss.driver.api.core.cql.Statement.NO_NOW_IN_SECONDS);
    assertThat(mut).isNotNull();
    assertThat(mut.flags & TrieMutation.FLAG_HAS_CLIENT_TIMESTAMP).isZero();
    long[] header = parseMutationHeaderStats(mut.entries.get(0).triePartitionUpdateBytes);
    assertThat(header[0]).isEqualTo(33L);
    assertThat(header[1]).isGreaterThan(VIntCoding.TIMESTAMP_EPOCH + 1_000_000_000L);
    assertThat(header[2]).isEqualTo(VIntCoding.DELETION_TIME_EPOCH);
    assertThat(header[3]).isEqualTo(0L);

    // 2. 15-year TTL without client nowInSec clamps placeholder base instead of falling back:
    // liveness(20) + cell(20 + 5) = 45.
    int longTtl = 15 * 365 * 24 * 60 * 60;
    BoundStatement withLongTtl = ps.boundStatementBuilder(1, "hello", longTtl).build();
    TrieMutation ttlMut =
        TrieMutationEncoder.tryEncode(
            withLongTtl,
            ProtocolConstants.ConsistencyLevel.ONE,
            ProtocolConstants.ConsistencyLevel.SERIAL,
            com.datastax.oss.driver.api.core.cql.Statement.NO_DEFAULT_TIMESTAMP,
            com.datastax.oss.driver.api.core.cql.Statement.NO_NOW_IN_SECONDS);
    assertThat(ttlMut).isNotNull();
    long[] ttlHeader = parseMutationHeaderStats(ttlMut.entries.get(0).triePartitionUpdateBytes);
    assertThat(ttlHeader[0]).isEqualTo(45L);
    assertThat(ttlHeader[2])
        .isGreaterThan(VIntCoding.DELETION_TIME_EPOCH)
        .isLessThanOrEqualTo(Integer.MAX_VALUE - 1L);
    assertThat(ttlHeader[3]).isEqualTo(longTtl);

    // 3. Explicit nowInSec + ttl == Integer.MAX_VALUE falls back cleanly.
    BoundStatement atLimit = ps.boundStatementBuilder(1, "hello", 10).build();
    TrieMutation limitMut =
        TrieMutationEncoder.tryEncode(
            atLimit,
            ProtocolConstants.ConsistencyLevel.ONE,
            ProtocolConstants.ConsistencyLevel.SERIAL,
            1_700_000_000_000_000L,
            Integer.MAX_VALUE - 10);
    assertThat(limitMut).isNull();

    // 4. Null cell tombstone on INSERT: liveness(8) + tombstone cell(20) = 28.
    BoundStatement nullCell = ps.boundStatementBuilder().setInt(0, 1).setToNull(1).build();
    TrieMutation nullMut =
        TrieMutationEncoder.tryEncode(
            nullCell,
            ProtocolConstants.ConsistencyLevel.ONE,
            ProtocolConstants.ConsistencyLevel.SERIAL,
            com.datastax.oss.driver.api.core.cql.Statement.NO_DEFAULT_TIMESTAMP,
            com.datastax.oss.driver.api.core.cql.Statement.NO_NOW_IN_SECONDS);
    assertThat(nullMut).isNotNull();
    long[] nullHeader = parseMutationHeaderStats(nullMut.entries.get(0).triePartitionUpdateBytes);
    assertThat(nullHeader[0]).isEqualTo(28L);
    assertThat(nullHeader[2]).isGreaterThan(VIntCoding.DELETION_TIME_EPOCH + 1000L);
  }

  private static long[] parseMutationHeaderStats(byte[] payload) {
    VIntCoding.ByteCursor bc = new VIntCoding.ByteCursor(payload, 0, payload.length);
    int pkLen = (int) bc.readUnsignedVInt();
    bc.pos += pkLen;
    bc.readUnsignedByte(); // flags
    bc.readUnsignedVInt(); // rows
    bc.readUnsignedVInt(); // tombstones
    long dataSize = bc.readUnsignedVInt();
    long minTs = VIntCoding.TIMESTAMP_EPOCH + bc.readUnsignedVInt();
    long minLdt = VIntCoding.DELETION_TIME_EPOCH + bc.readUnsignedVInt();
    long minTtl = bc.readUnsignedVInt();
    return new long[] {dataSize, minTs, minLdt, minTtl};
  }

  /**
   * Multi-partition Top-K segment over {@code (pk int PRIMARY KEY, title text, embedding
   * vector<float, dims>)}, whose rows are emitted in {@code pksInScoreOrder}.
   */
  private static TrieRows annTopKRows(int dims, int[] pksInScoreOrder) {
    RawType intType = RawType.PRIMITIVES.get(ProtocolConstants.DataType.INT);
    TrieLayoutDescriptor layout =
        new TrieLayoutDescriptor(
            TrieLayoutDescriptor.LAYOUT_VERSION_1,
            TrieLayoutDescriptor.PARTITIONER_MURMUR3,
            Collections.singletonList(intType),
            Collections.emptyList(),
            Arrays.asList(
                new TrieLayoutDescriptor.ProjectionSlot(
                    TrieLayoutDescriptor.SOURCE_PK_COMP,
                    0,
                    TrieLayoutDescriptor.COMPLEX_NONE,
                    null),
                new TrieLayoutDescriptor.ProjectionSlot(
                    TrieLayoutDescriptor.SOURCE_REGULAR_SIMPLE,
                    0,
                    TrieLayoutDescriptor.COMPLEX_NONE,
                    null),
                new TrieLayoutDescriptor.ProjectionSlot(
                    TrieLayoutDescriptor.SOURCE_REGULAR_SIMPLE,
                    1,
                    TrieLayoutDescriptor.COMPLEX_NONE,
                    null)));

    List<byte[]> keysInTrieOrder = new ArrayList<>();
    List<OnDiskTrieImmediateWriter.Entry> live = new ArrayList<>();
    for (int pk : pksInScoreOrder) {
      byte[] dk =
          ByteComparableCodec.encodeMurmur3DecoratedKey(ByteBuffer.allocate(4).putInt(0, pk));
      keysInTrieOrder.add(dk);
      byte[] rowKey = concat(dk, new byte[] {(byte) ByteComparableCodec.TERMINATOR});
      live.add(new OnDiskTrieImmediateWriter.Entry(dk, new byte[] {6}));
      live.add(new OnDiskTrieImmediateWriter.Entry(rowKey, new byte[] {8}));
      live.add(
          new OnDiskTrieImmediateWriter.Entry(
              concat(rowKey, ByteComparableCodec.encodeUnsignedVarInt(0)),
              cellPayload(("title-" + pk).getBytes(StandardCharsets.UTF_8))));
      live.add(
          new OnDiskTrieImmediateWriter.Entry(
              concat(rowKey, ByteComparableCodec.encodeUnsignedVarInt(1)),
              cellPayload(vectorBytes(dims, pk))));
    }
    live.sort((a, b) -> compareUnsigned(a.key, b.key));
    keysInTrieOrder.sort(TrieProtocolCodecAndCursorTest::compareUnsigned);
    byte[] trieBytes = OnDiskTrieImmediateWriter.writeDeletionAware(live, Collections.emptyList());

    int[] rowOrder = new int[pksInScoreOrder.length];
    for (int i = 0; i < pksInScoreOrder.length; i++) {
      byte[] dk =
          ByteComparableCodec.encodeMurmur3DecoratedKey(
              ByteBuffer.allocate(4).putInt(0, pksInScoreOrder[i]));
      for (int j = 0; j < keysInTrieOrder.size(); j++) {
        if (Arrays.equals(keysInTrieOrder.get(j), dk)) {
          rowOrder[i] = j;
        }
      }
    }

    TrieRows.Segment seg =
        new TrieRows.Segment(
            TrieRows.SEGMENT_FLAG_HAS_ROW_ORDER,
            pksInScoreOrder.length,
            null,
            VIntCoding.EncodingStats.NO_STATS,
            new int[0],
            new int[0],
            new int[] {0, 1},
            new int[] {0, 1},
            trieBytes.length,
            trieBytes,
            rowOrder);
    return new TrieRows(annTopKMetadata(dims), layout, Collections.singletonList(seg));
  }

  private static RowsMetadata annTopKMetadata(int dims) {
    return new RowsMetadata(
        Arrays.asList(
            new ColumnSpec(
                "ks", "t", "pk", 0, RawType.PRIMITIVES.get(ProtocolConstants.DataType.INT)),
            new ColumnSpec(
                "ks", "t", "title", 1, RawType.PRIMITIVES.get(ProtocolConstants.DataType.VARCHAR)),
            new ColumnSpec(
                "ks",
                "t",
                "embedding",
                2,
                new RawType.RawCustom(
                    "org.apache.cassandra.db.marshal.VectorType("
                        + "org.apache.cassandra.db.marshal.FloatType,"
                        + dims
                        + ")"))),
        null,
        null,
        null);
  }

  private static ColumnDefinitions annTopKDefinitions(int dims) {
    List<ColumnDefinition> defs = new ArrayList<>();
    for (ColumnSpec spec : annTopKMetadata(dims).columnSpecs) {
      defs.add(new DefaultColumnDefinition(spec, null));
    }
    return DefaultColumnDefinitions.valueOf(defs);
  }

  private static byte[] vectorBytes(int dims, int pk) {
    ByteBuffer bb = ByteBuffer.allocate(dims * 4);
    for (int i = 0; i < dims; i++) {
      bb.putFloat(pk * 10_000f + i);
    }
    return bb.array();
  }

  private static int segmentFlagsOffset(TrieRows rows) {
    return rows.metadata.encodedSize(false, ProtocolConstants.Version.V5)
        + rows.layout.encodedSize(ProtocolConstants.Version.V5)
        + VIntCoding.computeUnsignedVIntSize(rows.segments.size());
  }

  private static byte[] encode(TrieRows rows) {
    ByteBufPrimitiveCodec prim = new ByteBufPrimitiveCodec(UnpooledByteBufAllocator.DEFAULT);
    TrieRows.SubCodec codec = new TrieRows.SubCodec(ProtocolConstants.Version.V5);
    int size = codec.encodedSize(rows);
    ByteBuf buf = prim.allocate(size);
    try {
      codec.encode(buf, rows, prim);
      assertThat(buf.readableBytes()).isEqualTo(size);
      byte[] out = new byte[size];
      buf.readBytes(out);
      return out;
    } finally {
      buf.release();
    }
  }

  private static TrieRows decode(byte[] bytes) {
    ByteBufPrimitiveCodec prim = new ByteBufPrimitiveCodec(UnpooledByteBufAllocator.DEFAULT);
    ByteBuf buf = UnpooledByteBufAllocator.DEFAULT.buffer(bytes.length).writeBytes(bytes);
    try {
      TrieRows decoded =
          (TrieRows) new TrieRows.SubCodec(ProtocolConstants.Version.V5).decode(buf, prim);
      assertThat(buf.readableBytes()).isZero();
      return decoded;
    } finally {
      buf.release();
    }
  }

  private static TrieRows roundTrip(TrieRows rows) {
    return decode(encode(rows));
  }

  private static int compareUnsigned(byte[] a, byte[] b) {
    int n = Math.min(a.length, b.length);
    for (int i = 0; i < n; i++) {
      int c = (a[i] & 0xFF) - (b[i] & 0xFF);
      if (c != 0) {
        return c;
      }
    }
    return a.length - b.length;
  }

  private static byte[] cellPayload(byte[] value) {
    ByteArrayOutputStream out = new ByteArrayOutputStream(3 + value.length);
    out.write(9); // TYPE_CELL
    out.write(0); // flags = live non-expiring
    out.write(0); // tsDelta = 0
    out.write(value, 0, value.length);
    return out.toByteArray();
  }

  private static byte[] concat(byte[] a, byte[] b) {
    byte[] r = new byte[a.length + b.length];
    System.arraycopy(a, 0, r, 0, a.length);
    System.arraycopy(b, 0, r, a.length, b.length);
    return r;
  }
}
