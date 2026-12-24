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

import com.datastax.oss.driver.api.core.DefaultProtocolVersion;
import com.datastax.oss.driver.api.core.cql.ColumnDefinition;
import com.datastax.oss.driver.api.core.cql.ColumnDefinitions;
import com.datastax.oss.driver.api.core.cql.Row;
import com.datastax.oss.driver.api.core.data.CqlVector;
import com.datastax.oss.driver.api.core.type.codec.TypeCodec;
import com.datastax.oss.driver.api.core.type.codec.TypeCodecs;
import com.datastax.oss.driver.internal.core.cql.DefaultColumnDefinition;
import com.datastax.oss.driver.internal.core.cql.DefaultColumnDefinitions;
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
import org.junit.Test;

public class TrieProtocolCodecAndCursorTest {

  private static final RawType INT_TYPE = RawType.PRIMITIVES.get(ProtocolConstants.DataType.INT);
  private static final RawType TEXT_TYPE =
      RawType.PRIMITIVES.get(ProtocolConstants.DataType.VARCHAR);

  @Test
  public void should_decode_trie_rows_result_kind_0x40_through_v5_codecs() {
    TrieRows rows =
        mappingRows(
            Collections.singletonList(slot(TrieLayoutDescriptor.SOURCE_REGULAR_SIMPLE, -1)),
            Collections.singletonList("v"),
            null,
            null);
    byte[] body = encode(rows);
    ByteBuf frame = UnpooledByteBufAllocator.DEFAULT.buffer();
    frame.writeByte(0x80 | ProtocolConstants.Version.V5);
    frame.writeByte(0);
    frame.writeShort(1);
    frame.writeByte(ProtocolConstants.Opcode.RESULT);
    frame.writeInt(4 + body.length);
    frame.writeInt(0x40);
    frame.writeBytes(body);
    FrameCodec<ByteBuf> codec =
        new FrameCodec<>(
            new ByteBufPrimitiveCodec(UnpooledByteBufAllocator.DEFAULT),
            Compressor.none(),
            new TrieProtocolV5ClientCodecs());
    try {
      Frame decoded = codec.decode(frame);
      assertThat(decoded.message).isInstanceOf(TrieRows.class);
      assertThat(((TrieRows) decoded.message).totalRowCount()).isEqualTo(1);
    } finally {
      frame.release();
    }
  }

  @Test
  public void should_encode_layout_without_version_byte_or_static_and_regular_indexes() {
    TrieLayoutDescriptor layout =
        new TrieLayoutDescriptor(
            TrieLayoutDescriptor.PARTITIONER_MURMUR3,
            Collections.singletonList(INT_TYPE),
            Collections.singletonList(new TrieLayoutDescriptor.ClusteringComponent(INT_TYPE, true)),
            Arrays.asList(
                slot(TrieLayoutDescriptor.SOURCE_PK_COMP, 0),
                slot(TrieLayoutDescriptor.SOURCE_CK_COMP, 0),
                slot(TrieLayoutDescriptor.SOURCE_STATIC_SIMPLE, -1),
                new TrieLayoutDescriptor.ProjectionSlot(
                    TrieLayoutDescriptor.SOURCE_REGULAR_COMPLEX,
                    -1,
                    TrieLayoutDescriptor.COMPLEX_MAP,
                    TEXT_TYPE)));
    ByteBufPrimitiveCodec prim = new ByteBufPrimitiveCodec(UnpooledByteBufAllocator.DEFAULT);
    ByteBuf buf = prim.allocate(layout.encodedSize(ProtocolConstants.Version.V5));
    try {
      layout.encode(buf, prim, ProtocolConstants.Version.V5);
      byte[] bytes = new byte[buf.readableBytes()];
      buf.getBytes(0, bytes);
      assertThat(bytes)
          .containsExactly(
              0x00, // partitioner
              0x01, 0x00, 0x09, // pk: int
              0x01, 0x00, 0x09, 0x01, // ck: int, reversed
              0x04, // slots
              0x00, 0x00, // pk component 0
              0x01, 0x00, // ck component 0
              0x02, // static simple
              0x05, 0x00, 0x00, 0x0D); // regular complex map, keys text
      assertThat(TrieLayoutDescriptor.decode(buf, prim, ProtocolConstants.Version.V5))
          .isEqualTo(layout);
      assertThat(buf.readableBytes()).isZero();
    } finally {
      buf.release();
    }
  }

  @Test
  public void should_encode_segment_with_column_remap_and_row_order() {
    RowsMetadata noMetadata = new RowsMetadata(3, null, null, null);
    TrieRows.Segment remapped =
        new TrieRows.Segment(
            (byte)
                (TrieRows.SEGMENT_FLAG_SINGLE_PARTITION
                    | TrieRows.SEGMENT_FLAG_HAS_ROW_ORDER
                    | TrieRows.SEGMENT_FLAG_HAS_COLUMN_REMAP),
            2,
            ByteBuffer.allocate(4).putInt(0, 7),
            new int[0],
            new int[0],
            new int[] {0, 0},
            new int[] {1, 2},
            new byte[] {0x11, 0x22},
            new int[] {1, 0});
    byte[] encoded = encode(new TrieRows(noMetadata, null, Collections.singletonList(remapped)));
    assertThat(segmentBytes(encoded, noMetadata))
        .containsExactly(
            0x01, // segments
            0x19, // flags
            0x02, // rows
            0x04, 0x00, 0x00, 0x00, 0x07, // partition key
            0x00, // static map
            0x02, 0x00, 0x01, 0x00, 0x02, // regular map
            0x02, 0x11, 0x22, // live trie
            0x01, 0x00); // row order

    TrieRows.Segment decoded = decode(encoded).segments.get(0);
    assertThat(decoded.hasColumnRemap()).isTrue();
    assertThat(decoded.staticTrieColIds).isEmpty();
    assertThat(decoded.regularTrieColIds).containsExactly(0, 0);
    assertThat(decoded.regularResultSlots).containsExactly(1, 2);
    assertThat(decoded.liveTrieBytes).containsExactly(0x11, 0x22);
    assertThat(decoded.rowOrder).containsExactly(1, 0);

    TrieRows.Segment identity =
        new TrieRows.Segment(
            TrieRows.SEGMENT_FLAG_SINGLE_PARTITION,
            0,
            ByteBuffer.allocate(4).putInt(0, 7),
            new byte[0],
            null);
    assertThat(
            segmentBytes(
                encode(new TrieRows(noMetadata, null, Collections.singletonList(identity))),
                noMetadata))
        .containsExactly(0x01, 0x01, 0x00, 0x04, 0x00, 0x00, 0x00, 0x07, 0x00);
  }

  @Test
  public void should_map_static_and_regular_columns_by_position_without_remap() {
    // SELECT pk, ck, s, v, w
    TrieRows rows =
        mappingRows(
            Arrays.asList(
                slot(TrieLayoutDescriptor.SOURCE_PK_COMP, 0),
                slot(TrieLayoutDescriptor.SOURCE_CK_COMP, 0),
                slot(TrieLayoutDescriptor.SOURCE_STATIC_SIMPLE, -1),
                slot(TrieLayoutDescriptor.SOURCE_REGULAR_SIMPLE, -1),
                slot(TrieLayoutDescriptor.SOURCE_REGULAR_SIMPLE, -1)),
            Arrays.asList("pk", "ck", "s", "v", "w"),
            null,
            null);
    Row row = singleRow(roundTrip(rows));
    assertThat(row.getBytesUnsafe(0).getInt(0)).isEqualTo(7);
    assertThat(row.getBytesUnsafe(1).getInt(0)).isEqualTo(1);
    assertThat(row.getBytesUnsafe(2).getInt(0)).isEqualTo(5);
    assertThat(row.getBytesUnsafe(3).getInt(0)).isEqualTo(10);
    assertThat(text(row.getBytesUnsafe(4))).isEqualTo("x");
  }

  @Test
  public void should_ignore_trie_columns_past_projected_slots_without_remap() {
    // SELECT pk, v: static column 0 and regular column 1 (w) are in the trie but not projected.
    TrieRows rows =
        mappingRows(
            Arrays.asList(
                slot(TrieLayoutDescriptor.SOURCE_PK_COMP, 0),
                slot(TrieLayoutDescriptor.SOURCE_REGULAR_SIMPLE, -1)),
            Arrays.asList("pk", "v"),
            null,
            null);
    Row row = singleRow(roundTrip(rows));
    assertThat(row.getBytesUnsafe(0).getInt(0)).isEqualTo(7);
    assertThat(row.getBytesUnsafe(1).getInt(0)).isEqualTo(10);
  }

  @Test
  public void should_map_reordered_duplicate_and_static_columns_through_remap() {
    // SELECT w, v, v, s
    TrieRows rows =
        mappingRows(
            Arrays.asList(
                slot(TrieLayoutDescriptor.SOURCE_REGULAR_SIMPLE, -1),
                slot(TrieLayoutDescriptor.SOURCE_REGULAR_SIMPLE, -1),
                slot(TrieLayoutDescriptor.SOURCE_REGULAR_SIMPLE, -1),
                slot(TrieLayoutDescriptor.SOURCE_STATIC_SIMPLE, -1)),
            Arrays.asList("w", "v", "v", "s"),
            new int[][] {{0}, {3}},
            new int[][] {{1, 0, 0}, {0, 1, 2}});
    Row row = singleRow(roundTrip(rows));
    assertThat(text(row.getBytesUnsafe(0))).isEqualTo("x");
    assertThat(row.getBytesUnsafe(1).getInt(0)).isEqualTo(10);
    assertThat(row.getBytesUnsafe(2).getInt(0)).isEqualTo(10);
    assertThat(row.getBytesUnsafe(3).getInt(0)).isEqualTo(5);
  }

  @Test
  public void should_map_subset_projection_through_remap() {
    // SELECT w
    TrieRows rows =
        mappingRows(
            Collections.singletonList(slot(TrieLayoutDescriptor.SOURCE_REGULAR_SIMPLE, -1)),
            Collections.singletonList("w"),
            new int[][] {{}, {}},
            new int[][] {{1}, {0}});
    assertThat(text(singleRow(roundTrip(rows)).getBytesUnsafe(0))).isEqualTo("x");
  }

  @Test
  public void should_reject_column_remap_to_invalid_slot() {
    List<TrieLayoutDescriptor.ProjectionSlot> slots =
        Collections.singletonList(slot(TrieLayoutDescriptor.SOURCE_REGULAR_SIMPLE, -1));
    List<String> names = Collections.singletonList("v");

    TrieRows outOfRange = mappingRows(slots, names, new int[][] {{}, {}}, new int[][] {{0}, {1}});
    assertThatThrownBy(() -> decode(encode(outOfRange)))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("out of range");

    TrieRows staticToRegular =
        mappingRows(slots, names, new int[][] {{0}, {0}}, new int[][] {{}, {}});
    assertThatThrownBy(
            () ->
                staticToRegular
                    .rowIterator(staticToRegular.layout, definitions(slots, names), null)
                    .hasNext())
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("static column remap");
  }

  @Test
  public void should_reject_duplicate_and_excess_column_remap_slots() {
    List<TrieLayoutDescriptor.ProjectionSlot> slots =
        Arrays.asList(
            slot(TrieLayoutDescriptor.SOURCE_REGULAR_SIMPLE, -1),
            slot(TrieLayoutDescriptor.SOURCE_REGULAR_SIMPLE, -1));
    List<String> names = Arrays.asList("v", "w");

    TrieRows duplicate =
        mappingRows(slots, names, new int[][] {{}, {}}, new int[][] {{0, 1}, {1, 1}});
    assertThatThrownBy(() -> decode(encode(duplicate)))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("Duplicate TRIE_ROWS column remap slot 1");
    TrieRows skipped =
        decode(
            encode(new TrieRows(new RowsMetadata(2, null, null, null), null, duplicate.segments)));
    assertThatThrownBy(
            () -> skipped.rowIterator(duplicate.layout, definitions(slots, names), null).hasNext())
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("Duplicate TRIE_ROWS column remap slot 1");

    TrieRows excess =
        mappingRows(slots, names, new int[][] {{}, {}}, new int[][] {{0, 1, 0}, {0, 1, 0}});
    assertThatThrownBy(() -> decode(encode(excess)))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("3 entries for 2 projection slots");
  }

  @Test
  public void should_reject_unknown_segment_flags() {
    TrieRows rows =
        mappingRows(
            Collections.singletonList(slot(TrieLayoutDescriptor.SOURCE_REGULAR_SIMPLE, -1)),
            Collections.singletonList("v"),
            null,
            null);
    for (int flag : new int[] {0x20, 0x40, 0x80}) {
      byte[] encoded = encode(rows);
      encoded[segmentFlagsOffset(rows)] |= (byte) flag;
      assertThatThrownBy(() -> decode(encoded))
          .isInstanceOf(IllegalArgumentException.class)
          .hasMessageContaining("Unknown TRIE_ROWS segment flags");
    }
  }

  @Test
  public void should_reject_segment_with_more_rows_than_declared() {
    List<TrieLayoutDescriptor.ProjectionSlot> slots =
        Collections.singletonList(slot(TrieLayoutDescriptor.SOURCE_REGULAR_SIMPLE, -1));
    List<String> names = Collections.singletonList("v");
    TrieRows rows = mappingRows(slots, names, null, null);
    TrieRows.Segment segment = rows.segments.get(0);
    TrieRows.Segment empty =
        new TrieRows.Segment(
            segment.segmentFlags, 0, segment.singlePartitionKey, segment.liveTrieBytes, null);
    TrieRows declaredEmpty =
        new TrieRows(rows.metadata, rows.layout, Collections.singletonList(empty));
    assertThatThrownBy(
            () -> declaredEmpty.rowIterator(rows.layout, definitions(slots, names), null).hasNext())
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("more rows than declared");
  }

  @Test
  public void should_reject_layout_with_invalid_key_component_or_complex_kind() {
    assertThatThrownBy(() -> decodeLayout(slot(TrieLayoutDescriptor.SOURCE_PK_COMP, 1)))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("partition key component 1 of 1");
    assertThatThrownBy(() -> decodeLayout(slot(TrieLayoutDescriptor.SOURCE_CK_COMP, 1)))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("clustering key component 1 of 1");
    assertThatThrownBy(
            () ->
                decodeLayout(
                    new TrieLayoutDescriptor.ProjectionSlot(
                        TrieLayoutDescriptor.SOURCE_REGULAR_COMPLEX, -1, (byte) 4, TEXT_TYPE)))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("Invalid complex kind 4");
  }

  @Test
  public void should_omit_layout_when_metadata_is_skipped() {
    List<TrieLayoutDescriptor.ProjectionSlot> slots =
        Arrays.asList(
            slot(TrieLayoutDescriptor.SOURCE_PK_COMP, 0),
            slot(TrieLayoutDescriptor.SOURCE_REGULAR_SIMPLE, -1));
    List<String> names = Arrays.asList("pk", "v");
    TrieRows full = mappingRows(slots, names, null, null);
    RowsMetadata noMetadata = new RowsMetadata(2, null, null, null);
    assertThat(noMetadata.flags & ProtocolConstants.RowsFlag.NO_METADATA).isNotZero();

    byte[] fullBytes = encode(full);
    byte[] skippedBytes = encode(new TrieRows(noMetadata, null, full.segments));
    assertThat(segmentBytes(skippedBytes, noMetadata))
        .isEqualTo(
            Arrays.copyOfRange(
                fullBytes,
                full.metadata.encodedSize(false, ProtocolConstants.Version.V5)
                    + full.layout.encodedSize(ProtocolConstants.Version.V5),
                fullBytes.length));

    TrieRows decoded = decode(skippedBytes);
    assertThat(decoded.layout).isNull();
    Row row = decoded.rowIterator(full.layout, definitions(slots, names), null).next();
    assertThat(row.getBytesUnsafe(1).getInt(0)).isEqualTo(10);

    assertThatThrownBy(() -> new TrieRows(noMetadata, full.layout, full.segments))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> new TrieRows(full.metadata, null, full.segments))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  public void shouldRoundTripOnDiskTrieWriterAndCursorForwardAndReverseAndBitmap() {
    // More children than a sparse node has
    List<OnDiskTrieImmediateWriter.Entry> entries = new ArrayList<>();
    entries.add(
        new OnDiskTrieImmediateWriter.Entry(new byte[0], new byte[] {6})); // root PARTITION_MARKER
    for (int i = 0; i < 33; i++) {
      byte[] key = new byte[] {(byte) (0x20 + i), 0x11, 0x22};
      byte[] val = new byte[] {(byte) 9, (byte) i};
      entries.add(new OnDiskTrieImmediateWriter.Entry(key, val));
    }
    byte[] bytes = OnDiskTrieImmediateWriter.write(entries);

    // Forward walk
    OnDiskTrieCursor fwd = new OnDiskTrieCursor(bytes, bytes.length, false);
    List<Integer> fwdSeen = new ArrayList<>();
    while (fwd.nextPayload()) {
      if (fwd.pathLength() == 3) {
        fwdSeen.add(fwd.backingBuffer()[fwd.payloadStart()] & 0xFF);
      }
    }
    assertThat(fwdSeen).hasSize(33);
    for (int i = 0; i < 33; i++) {
      assertThat(fwdSeen.get(i)).isEqualTo(i);
    }

    // Reverse walk
    OnDiskTrieCursor rev = new OnDiskTrieCursor(bytes, bytes.length, true);
    List<Integer> revSeen = new ArrayList<>();
    while (rev.nextPayload()) {
      if (rev.pathLength() == 3) {
        revSeen.add(rev.backingBuffer()[rev.payloadStart()] & 0xFF);
      }
    }
    assertThat(revSeen).hasSize(33);
    for (int i = 0; i < 33; i++) {
      assertThat(revSeen.get(i)).isEqualTo(32 - i);
    }
  }

  @Test
  public void shouldIterateReversedSinglePartitionTrieRowsWithStaticRowAndImmutableRetention() {
    RawType intType = RawType.PRIMITIVES.get(ProtocolConstants.DataType.INT);
    RawType textType = RawType.PRIMITIVES.get(ProtocolConstants.DataType.VARCHAR);

    TrieLayoutDescriptor layout =
        new TrieLayoutDescriptor(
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
                    -1,
                    TrieLayoutDescriptor.COMPLEX_NONE,
                    null),
                new TrieLayoutDescriptor.ProjectionSlot(
                    TrieLayoutDescriptor.SOURCE_REGULAR_SIMPLE,
                    -1,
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
            concat(staticPrefix, ByteComparableEncoder.encodeUnsignedVarInt(0)),
            cellPayload("st".getBytes(StandardCharsets.UTF_8))));

    for (int ck = 1; ck <= 2; ck++) {
      byte[] ckKey =
          ByteComparableEncoder.encodeClustering(
              layout.clusteringComponents,
              Collections.singletonList(ByteBuffer.allocate(4).putInt(0, ck)));
      live.add(new OnDiskTrieImmediateWriter.Entry(ckKey, new byte[] {8}));
      byte[] valBytes = ByteBuffer.allocate(4).putInt(0, ck * 100).array();
      live.add(
          new OnDiskTrieImmediateWriter.Entry(
              concat(ckKey, ByteComparableEncoder.encodeUnsignedVarInt(0)), cellPayload(valBytes)));
    }
    byte[] trieBytes = OnDiskTrieImmediateWriter.write(live);

    TrieRows.Segment seg =
        new TrieRows.Segment(
            (byte)
                (TrieRows.SEGMENT_FLAG_SINGLE_PARTITION
                    | TrieRows.SEGMENT_FLAG_REVERSED
                    | TrieRows.SEGMENT_FLAG_HAS_STATIC_ROW),
            2,
            ByteBuffer.allocate(4).putInt(0, 7),
            trieBytes,
            null);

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

    CountingIterator<Row> it = trieRows.rowIterator(trieRows.layout, defs, null);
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
  public void
      should_preserve_ascending_list_order_on_reversed_trie_rows_and_return_readonly_slices() {
    RawType intType = RawType.PRIMITIVES.get(ProtocolConstants.DataType.INT);
    RawType textType = RawType.PRIMITIVES.get(ProtocolConstants.DataType.VARCHAR);
    RawType listType = new RawType.RawList(textType);

    TrieLayoutDescriptor layout =
        new TrieLayoutDescriptor(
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
                    -1,
                    TrieLayoutDescriptor.COMPLEX_LIST,
                    intType)));

    byte[] ck1 =
        ByteComparableEncoder.encodeClustering(
            layout.clusteringComponents,
            Collections.singletonList(ByteBuffer.allocate(4).putInt(0, 1)));
    byte[] col0 = ByteComparableEncoder.encodeUnsignedVarInt(0);
    byte[] p1 = ByteComparableEncoder.encodeCellPath(intType, ByteBuffer.allocate(4).putInt(0, 1));
    byte[] p2 = ByteComparableEncoder.encodeCellPath(intType, ByteBuffer.allocate(4).putInt(0, 2));
    byte[] p3 = ByteComparableEncoder.encodeCellPath(intType, ByteBuffer.allocate(4).putInt(0, 3));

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
    byte[] trieBytes = OnDiskTrieImmediateWriter.write(entries);

    TrieRows.Segment seg =
        new TrieRows.Segment(
            (byte) (TrieRows.SEGMENT_FLAG_SINGLE_PARTITION | TrieRows.SEGMENT_FLAG_REVERSED),
            1,
            ByteBuffer.allocate(4).putInt(0, 7),
            trieBytes,
            null);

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

    CountingIterator<Row> it = trieRows.rowIterator(trieRows.layout, defs, null);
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
        OnDiskTrieImmediateWriter.write(
            Collections.singletonList(new OnDiskTrieImmediateWriter.Entry(deepKey, payload)));
    OnDiskTrieCursor cursor = new OnDiskTrieCursor(trieBytes, trieBytes.length, false);
    assertThat(cursor.nextPayload()).isTrue();
    assertThat(cursor.pathLength()).isEqualTo(deepKey.length);
    assertThat(Arrays.copyOf(cursor.pathBytes(), cursor.pathLength())).isEqualTo(deepKey);
    assertThat(payload(cursor)).isEqualTo(payload);
    assertThat(cursor.nextPayload()).isFalse();
  }

  @Test
  public void should_reject_malformed_trie_cursor_root_and_truncated_prefix() {
    byte[] buf = new byte[] {(byte) 0xF0}; // PREFIX with neither descent nor ascent
    assertThatThrownBy(() -> new OnDiskTrieCursor(buf, buf.length, false))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> new OnDiskTrieCursor(buf, 99, false))
        .isInstanceOf(IllegalArgumentException.class);
    // Chained PREFIX nodes (two PREFIX_HAS_DESCENT | PREFIX_HAS_CHILD stacked)
    byte[] chainedPrefix = new byte[] {0x00, 0x00, (byte) 0xF5, 0x00, (byte) 0xF5};
    assertThatThrownBy(() -> new OnDiskTrieCursor(chainedPrefix, chainedPrefix.length, false))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  public void should_reject_empty_trie_bytes_with_nonzero_segment_row_count() {
    RawType intType = RawType.PRIMITIVES.get(ProtocolConstants.DataType.INT);
    TrieLayoutDescriptor layout =
        new TrieLayoutDescriptor(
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
            new byte[0],
            null);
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
    assertThatThrownBy(() -> trieRows.rowIterator(trieRows.layout, defs, null).hasNext())
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("row count mismatch");
  }

  @Test
  public void should_reject_truncated_uuid_and_malformed_varint_decimal() {
    RawType uuidType = RawType.PRIMITIVES.get(ProtocolConstants.DataType.UUID);
    RawType varintType = RawType.PRIMITIVES.get(ProtocolConstants.DataType.VARINT);
    RawType decimalType = RawType.PRIMITIVES.get(ProtocolConstants.DataType.DECIMAL);
    assertThat(decodeType(uuidType, new byte[16]).remaining()).isEqualTo(16);
    assertThatThrownBy(() -> decodeType(uuidType, new byte[15]))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("Unexpected EOF");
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
    assertThatThrownBy(() -> decodeType(varintType, badVarint))
        .isInstanceOf(IllegalArgumentException.class);
    byte[] badDec =
        new byte[] {(byte) 0xC4, 0x7F, (byte) 0xFF, (byte) 0xFF, (byte) 0xFF, (byte) 0x81, 0x00};
    assertThatThrownBy(() -> decodeType(decimalType, badDec))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  public void should_round_trip_and_emit_rows_in_row_order_with_vector_column() {
    int dims = 1536;
    int[] pksInScoreOrder = {4, 2, 5, 1, 3};
    TrieRows decoded = roundTrip(annTopKRows(dims, pksInScoreOrder));

    assertThat(decoded.segments).hasSize(1);
    assertThat(decoded.segments.get(0).hasRowOrder()).isTrue();
    CountingIterator<Row> it = decoded.rowIterator(decoded.layout, annTopKDefinitions(dims), null);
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
  }

  @Test
  public void should_reject_row_order_on_multi_segment_rows() {
    TrieRows single = annTopKRows(4, new int[] {2, 1});
    TrieRows.Segment seg = single.segments.get(0);
    TrieRows.Segment plain =
        new TrieRows.Segment((byte) 0, seg.segmentRowCount, null, seg.liveTrieBytes, null);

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
            TrieRows.SEGMENT_FLAG_HAS_ROW_ORDER, 0, null, realSeg.liveTrieBytes, new int[0]);
    TrieRows badOrdered =
        new TrieRows(nonEmpty.metadata, nonEmpty.layout, Collections.singletonList(zeroDeclared));
    assertThatThrownBy(
            () -> badOrdered.rowIterator(badOrdered.layout, annTopKDefinitions(4), null).hasNext())
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("more rows than declared");

    // 2. Ordered single-partition segment with a static set caches the assembled buffer across
    // rows.
    TrieLayoutDescriptor layout =
        new TrieLayoutDescriptor(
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
                    -1,
                    TrieLayoutDescriptor.COMPLEX_SET,
                    textType)));

    List<OnDiskTrieImmediateWriter.Entry> entries = new ArrayList<>();
    entries.add(new OnDiskTrieImmediateWriter.Entry(new byte[0], new byte[] {1}));
    byte[] staticPrefix = new byte[] {(byte) ByteComparableCodec.EXCLUDED};
    entries.add(new OnDiskTrieImmediateWriter.Entry(staticPrefix, new byte[] {8}));
    byte[] staticCol = concat(staticPrefix, ByteComparableEncoder.encodeUnsignedVarInt(0));
    entries.add(new OnDiskTrieImmediateWriter.Entry(staticCol, new byte[] {5}));
    byte[] elemPath =
        concat(
            staticCol,
            ByteComparableEncoder.encodeCellPath(
                textType, ByteBuffer.wrap("shared-elem".getBytes(StandardCharsets.UTF_8))));
    entries.add(new OnDiskTrieImmediateWriter.Entry(elemPath, cellPayload(new byte[0])));
    for (int ck = 1; ck <= 2; ck++) {
      byte[] ckKey =
          ByteComparableEncoder.encodeClustering(
              layout.clusteringComponents,
              Collections.singletonList(ByteBuffer.allocate(4).putInt(0, ck)));
      entries.add(new OnDiskTrieImmediateWriter.Entry(ckKey, new byte[] {0x20}));
    }
    entries.sort((a, b) -> compareUnsigned(a.key, b.key));
    byte[] trieBytes = OnDiskTrieImmediateWriter.write(entries);

    TrieRows.Segment seg =
        new TrieRows.Segment(
            (byte)
                (TrieRows.SEGMENT_FLAG_SINGLE_PARTITION
                    | TrieRows.SEGMENT_FLAG_HAS_STATIC_ROW
                    | TrieRows.SEGMENT_FLAG_HAS_ROW_ORDER),
            2,
            ByteBuffer.allocate(4).putInt(0, 7),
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
    orderedStatic.rowIterator(orderedStatic.layout, defs, null).forEachRemaining(out::add);
    assertThat(out).hasSize(2);
    assertThat(out.get(0).getBytesUnsafe(1).getInt(0)).isEqualTo(2);
    assertThat(out.get(1).getBytesUnsafe(1).getInt(0)).isEqualTo(1);
    ByteBuffer s0 = out.get(0).getBytesUnsafe(2);
    ByteBuffer s1 = out.get(1).getBytesUnsafe(2);
    assertThat(s0).isEqualTo(s1);
    assertThat(s0).isNotSameAs(s1);
  }

  @Test
  public void should_accept_partition_data_with_extra_payload() {
    TrieLayoutDescriptor layout = keyAndValueLayout(false);
    byte[] partitionData = new byte[100];
    Arrays.fill(partitionData, (byte) 0x40);
    partitionData[0] = 10;

    List<OnDiskTrieImmediateWriter.Entry> single = new ArrayList<>();
    single.add(new OnDiskTrieImmediateWriter.Entry(new byte[0], partitionData));
    addRow(single, layout, new byte[0], "a", "v1");
    assertThat(
            readRows(
                layout,
                TrieRows.SEGMENT_FLAG_SINGLE_PARTITION,
                1,
                ByteBuffer.wrap(utf8("k")),
                single))
        .containsExactly("k a v1");

    List<OnDiskTrieImmediateWriter.Entry> multi = new ArrayList<>();
    List<String> expected = new ArrayList<>();
    List<byte[]> keys = new ArrayList<>();
    for (String pk : Arrays.asList("k1", "k2")) {
      byte[] key = ByteComparableEncoder.encodeMurmur3DecoratedKey(ByteBuffer.wrap(utf8(pk)));
      multi.add(new OnDiskTrieImmediateWriter.Entry(key, partitionData));
      addRow(multi, layout, key, "a", pk + "-v1");
      addRow(multi, layout, key, "b", pk + "-v2");
      keys.add(key);
      int at = compareUnsigned(keys.get(0), key) <= 0 ? expected.size() : 0;
      expected.addAll(at, Arrays.asList(pk + " a " + pk + "-v1", pk + " b " + pk + "-v2"));
    }
    assertThat(readRows(layout, (byte) 0, 4, null, multi)).isEqualTo(expected);
  }

  @Test
  public void should_decode_clusterings_that_extend_the_previous_one_with_zeros() {
    for (boolean descending : new boolean[] {false, true}) {
      TrieLayoutDescriptor layout = keyAndValueLayout(descending);
      List<String> clusterings =
          Arrays.asList("", "\0", "\0\0", "\0a", "a", "a\0", "a\0\0", "a\0b", "ab");
      List<OnDiskTrieImmediateWriter.Entry> live = new ArrayList<>();
      live.add(new OnDiskTrieImmediateWriter.Entry(new byte[0], new byte[] {6}));
      List<String> expected = new ArrayList<>();
      for (String ck : clusterings) {
        addRow(live, layout, new byte[0], ck, "v" + ck);
        expected.add("k " + ck + " v" + ck);
      }
      if (descending) {
        Collections.reverse(expected);
      }
      ByteBuffer key = ByteBuffer.wrap(utf8("k"));
      byte flags = TrieRows.SEGMENT_FLAG_SINGLE_PARTITION;
      assertThat(readRows(layout, flags, expected.size(), key, live)).isEqualTo(expected);

      Collections.reverse(expected);
      flags |= TrieRows.SEGMENT_FLAG_REVERSED;
      assertThat(readRows(layout, flags, expected.size(), key, live)).isEqualTo(expected);
    }
  }

  @Test
  public void should_reuse_leading_clustering_components_and_keep_rows_independent() {
    TrieLayoutDescriptor.ClusteringComponent text =
        new TrieLayoutDescriptor.ClusteringComponent(TEXT_TYPE, false);
    TrieLayoutDescriptor layout =
        new TrieLayoutDescriptor(
            TrieLayoutDescriptor.PARTITIONER_MURMUR3,
            Collections.singletonList(TEXT_TYPE),
            Arrays.asList(text, text),
            Arrays.asList(
                slot(TrieLayoutDescriptor.SOURCE_CK_COMP, 0),
                slot(TrieLayoutDescriptor.SOURCE_CK_COMP, 1),
                slot(TrieLayoutDescriptor.SOURCE_REGULAR_SIMPLE, -1)));
    String[][] clusterings = {
      {"a", "w"}, {"a", "x"}, {"a", "y"}, {"a\0", "x"}, {"a\0b", "x"}, {"b", null}
    };
    List<OnDiskTrieImmediateWriter.Entry> live = new ArrayList<>();
    live.add(new OnDiskTrieImmediateWriter.Entry(new byte[0], new byte[] {6}));
    for (String[] ck : clusterings) {
      byte[] rowKey =
          ByteComparableEncoder.encodeClustering(
              layout.clusteringComponents,
              Arrays.asList(
                  ByteBuffer.wrap(utf8(ck[0])),
                  ck[1] == null ? null : ByteBuffer.wrap(utf8(ck[1]))));
      live.add(new OnDiskTrieImmediateWriter.Entry(rowKey, new byte[] {8}));
      if (ck[1] != null) {
        live.add(
            new OnDiskTrieImmediateWriter.Entry(
                concat(rowKey, ByteComparableEncoder.encodeUnsignedVarInt(0)),
                cellPayload(utf8(ck[0] + ck[1]))));
      }
    }
    List<Row> rows =
        decodeRows(
            layout,
            TrieRows.SEGMENT_FLAG_SINGLE_PARTITION,
            clusterings.length,
            ByteBuffer.wrap(utf8("k")),
            live);

    // Consuming the buffers of some rows leaves the others unread.
    for (int row = 0; row < rows.size(); row += 2) {
      for (int i = 0; i < 3; i++) {
        ByteBuffer bytes = rows.get(row).getBytesUnsafe(i);
        if (bytes != null) {
          assertThat(bytes.isReadOnly()).isTrue();
          bytes.position(bytes.limit());
        }
      }
    }
    for (int i = 1; i < clusterings.length; i += 2) {
      Row row = rows.get(i);
      String second = clusterings[i][1];
      assertThat(text(row.getBytesUnsafe(0))).isEqualTo(clusterings[i][0]);
      if (second == null) {
        assertThat(row.getBytesUnsafe(1)).isNull();
        assertThat(row.getBytesUnsafe(2)).isNull();
      } else {
        assertThat(text(row.getBytesUnsafe(1))).isEqualTo(second);
        assertThat(text(row.getBytesUnsafe(2))).isEqualTo(clusterings[i][0] + second);
      }
    }
  }

  @Test
  public void should_reject_row_outside_of_a_partition() {
    TrieLayoutDescriptor layout = keyAndValueLayout(false);
    byte[] key = ByteComparableEncoder.encodeMurmur3DecoratedKey(ByteBuffer.wrap(utf8("k")));
    List<OnDiskTrieImmediateWriter.Entry> live = new ArrayList<>();
    addRow(live, layout, key, "a", "v");
    assertThatThrownBy(() -> readRows(layout, (byte) 0, 1, null, live))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("outside of a partition");
  }

  @Test
  public void should_read_map_and_udt_with_expiring_cells() {
    RawType smallint = RawType.PRIMITIVES.get(ProtocolConstants.DataType.SMALLINT);
    TrieLayoutDescriptor layout =
        new TrieLayoutDescriptor(
            TrieLayoutDescriptor.PARTITIONER_MURMUR3,
            Collections.singletonList(TEXT_TYPE),
            Collections.singletonList(
                new TrieLayoutDescriptor.ClusteringComponent(TEXT_TYPE, false)),
            Arrays.asList(
                new TrieLayoutDescriptor.ProjectionSlot(
                    TrieLayoutDescriptor.SOURCE_REGULAR_COMPLEX,
                    -1,
                    TrieLayoutDescriptor.COMPLEX_MAP,
                    TEXT_TYPE),
                new TrieLayoutDescriptor.ProjectionSlot(
                    TrieLayoutDescriptor.SOURCE_REGULAR_COMPLEX,
                    -1,
                    TrieLayoutDescriptor.COMPLEX_UDT,
                    smallint)));
    byte[] row1 = clusteringKey(layout, "a");
    byte[] row2 = clusteringKey(layout, "b");
    byte[] map = ByteComparableEncoder.encodeUnsignedVarInt(0);
    byte[] udt = ByteComparableEncoder.encodeUnsignedVarInt(1);
    byte[] mapKey = ByteComparableEncoder.encodeCellPath(TEXT_TYPE, ByteBuffer.wrap(utf8("key")));
    byte[] field1 =
        ByteComparableEncoder.encodeCellPath(
            smallint, ByteBuffer.allocate(2).putShort(0, (short) 1));
    // An expiring cell with tsDelta = 200 and ldtDelta = 300 in two bytes, ttlDelta = 5
    byte[] expiring = {0x46, (byte) 0x80, (byte) 200, (byte) 0x81, 0x2C, 5, 'x', 'y'};
    // An expiring cell with the times of the segment
    byte[] expiringAtMinimum = {0x42, 'x', 'y'};
    List<OnDiskTrieImmediateWriter.Entry> live =
        Arrays.asList(
            new OnDiskTrieImmediateWriter.Entry(new byte[0], new byte[] {6}),
            new OnDiskTrieImmediateWriter.Entry(row1, new byte[] {8}),
            new OnDiskTrieImmediateWriter.Entry(concat(concat(row1, map), mapKey), expiring),
            new OnDiskTrieImmediateWriter.Entry(
                concat(concat(row1, udt), field1), expiringAtMinimum),
            new OnDiskTrieImmediateWriter.Entry(row2, new byte[] {8}));
    List<Row> rows =
        decodeRows(
            layout, TrieRows.SEGMENT_FLAG_SINGLE_PARTITION, 2, ByteBuffer.wrap(utf8("k")), live);
    assertThat(rows.get(0).getBytesUnsafe(0))
        .isEqualTo(
            ByteBuffer.wrap(
                new byte[] {0, 0, 0, 1, 0, 0, 0, 3, 'k', 'e', 'y', 0, 0, 0, 2, 'x', 'y'}));
    assertThat(rows.get(0).getBytesUnsafe(1))
        .isEqualTo(ByteBuffer.wrap(new byte[] {-1, -1, -1, -1, 0, 0, 0, 2, 'x', 'y'}));
    assertThat(rows.get(1).getBytesUnsafe(0)).isNull();
    assertThat(rows.get(1).getBytesUnsafe(1)).isNull();
  }

  @Test
  public void should_read_cells_with_the_times_of_their_row() {
    TrieLayoutDescriptor layout = keyAndValueLayout(false);
    byte[] column = ByteComparableEncoder.encodeUnsignedVarInt(0);
    // Rows with a timestamp delta of 200, and one that also has an expiration time and a TTL.
    byte[] liveness = {0x24, (byte) 0x80, (byte) 200};
    byte[] expiringLiveness = {0x26, (byte) 0x80, (byte) 200, (byte) 0x81, 0x2C, 5};
    // A row without a liveness that only holds the times of its cells.
    byte[] cellTimes = {0x25, (byte) 0x80, (byte) 200};
    List<OnDiskTrieImmediateWriter.Entry> live = new ArrayList<>();
    live.add(new OnDiskTrieImmediateWriter.Entry(new byte[0], new byte[] {6}));
    byte[][] rowPayloads = {liveness, expiringLiveness, cellTimes};
    byte[] cell = {0x48, 'v'};
    for (int i = 0; i < rowPayloads.length; i++) {
      byte[] row = clusteringKey(layout, "row" + i);
      live.add(new OnDiskTrieImmediateWriter.Entry(row, rowPayloads[i]));
      live.add(new OnDiskTrieImmediateWriter.Entry(concat(row, column), cell));
    }
    List<Row> rows =
        decodeRows(
            layout,
            TrieRows.SEGMENT_FLAG_SINGLE_PARTITION,
            rowPayloads.length,
            ByteBuffer.wrap(utf8("k")),
            live);
    for (int i = 0; i < rowPayloads.length; i++) {
      assertThat(rows.get(i).getBytesUnsafe(1)).isEqualTo(ByteBuffer.wrap(utf8("row" + i)));
      assertThat(rows.get(i).getBytesUnsafe(2)).isEqualTo(ByteBuffer.wrap(utf8("v")));
    }
  }

  @Test
  public void should_reject_deleted_cells_unknown_payloads_and_column_ids() {
    // deleted cells with the times of the segment, of their own and of the row
    for (int header : new int[] {0x41, 0x45, 0x49}) {
      assertCellRejected(header, ByteComparableEncoder.encodeUnsignedVarInt(0), "Deleted cell");
    }
    for (int header : new int[] {0x60, 0x68, 0x7F}) {
      assertCellRejected(
          header, ByteComparableEncoder.encodeUnsignedVarInt(0), "Unknown TRIE_ROWS");
    }
    for (long id : new long[] {1L << 31, 1L << 32, -1L}) {
      assertCellRejected(0x48, ByteComparableEncoder.encodeUnsignedVarInt(id), "column id");
    }
  }

  private static void assertCellRejected(int header, byte[] column, String message) {
    TrieLayoutDescriptor layout = keyAndValueLayout(false);
    byte[] row = clusteringKey(layout, "row");
    List<OnDiskTrieImmediateWriter.Entry> live =
        Arrays.asList(
            new OnDiskTrieImmediateWriter.Entry(new byte[0], new byte[] {6}),
            new OnDiskTrieImmediateWriter.Entry(row, new byte[] {0x24, 5}),
            new OnDiskTrieImmediateWriter.Entry(
                concat(row, column), new byte[] {(byte) header, 3, 3, 3}));
    assertThatThrownBy(
            () ->
                decodeRows(
                    layout,
                    TrieRows.SEGMENT_FLAG_SINGLE_PARTITION,
                    1,
                    ByteBuffer.wrap(utf8("k")),
                    live))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining(message);
  }

  private static ByteBuffer decodeType(RawType type, byte[] encoded) {
    return ByteComparableCodec.readType(
        type, new ByteComparableCodec.Peekable(encoded, 0, encoded.length));
  }

  private static byte[] payload(OnDiskTrieCursor cursor) {
    byte[] rest =
        Arrays.copyOfRange(
            cursor.backingBuffer(),
            cursor.payloadStart(),
            cursor.payloadStart() + cursor.payloadLength());
    return concat(new byte[] {(byte) cursor.payloadHeader()}, rest);
  }

  /** Layout of {@code SELECT pk, ck, v} over {@code (pk text, ck text, v text)}. */
  private static TrieLayoutDescriptor keyAndValueLayout(boolean descending) {
    return new TrieLayoutDescriptor(
        TrieLayoutDescriptor.PARTITIONER_MURMUR3,
        Collections.singletonList(TEXT_TYPE),
        Collections.singletonList(
            new TrieLayoutDescriptor.ClusteringComponent(TEXT_TYPE, descending)),
        Arrays.asList(
            slot(TrieLayoutDescriptor.SOURCE_PK_COMP, 0),
            slot(TrieLayoutDescriptor.SOURCE_CK_COMP, 0),
            slot(TrieLayoutDescriptor.SOURCE_REGULAR_SIMPLE, -1)));
  }

  private static byte[] clusteringKey(TrieLayoutDescriptor layout, String ck) {
    return ByteComparableEncoder.encodeClustering(
        layout.clusteringComponents, Collections.singletonList(ByteBuffer.wrap(utf8(ck))));
  }

  private static void addRow(
      List<OnDiskTrieImmediateWriter.Entry> live,
      TrieLayoutDescriptor layout,
      byte[] partitionPrefix,
      String ck,
      String v) {
    byte[] rowKey = concat(partitionPrefix, clusteringKey(layout, ck));
    live.add(new OnDiskTrieImmediateWriter.Entry(rowKey, new byte[] {8}));
    live.add(
        new OnDiskTrieImmediateWriter.Entry(
            concat(rowKey, ByteComparableEncoder.encodeUnsignedVarInt(0)), cellPayload(utf8(v))));
  }

  /** Iterates over all rows of a segment before any of them is read. */
  private static List<Row> decodeRows(
      TrieLayoutDescriptor layout,
      byte flags,
      int rowCount,
      ByteBuffer partitionKey,
      List<OnDiskTrieImmediateWriter.Entry> live) {
    List<ColumnSpec> specs = new ArrayList<>();
    List<ColumnDefinition> defs = new ArrayList<>();
    for (int i = 0; i < layout.projectionSlots.size(); i++) {
      specs.add(new ColumnSpec("ks", "t", "c" + i, i, TEXT_TYPE));
      defs.add(new DefaultColumnDefinition(specs.get(i), null));
    }
    TrieRows.Segment segment =
        new TrieRows.Segment(
            flags, rowCount, partitionKey, OnDiskTrieImmediateWriter.write(live), null);
    TrieRows trieRows =
        roundTrip(
            new TrieRows(
                new RowsMetadata(specs, null, null, null),
                layout,
                Collections.singletonList(segment)));
    List<Row> rows = new ArrayList<>();
    trieRows
        .rowIterator(trieRows.layout, DefaultColumnDefinitions.valueOf(defs), null)
        .forEachRemaining(rows::add);
    return rows;
  }

  /** Returns the text columns of each row, separated by spaces. */
  private static List<String> readRows(
      TrieLayoutDescriptor layout,
      byte flags,
      int rowCount,
      ByteBuffer partitionKey,
      List<OnDiskTrieImmediateWriter.Entry> live) {
    List<String> result = new ArrayList<>();
    for (Row row : decodeRows(layout, flags, rowCount, partitionKey, live)) {
      result.add(
          text(row.getBytesUnsafe(0))
              + " "
              + text(row.getBytesUnsafe(1))
              + " "
              + text(row.getBytesUnsafe(2)));
    }
    return result;
  }

  private static byte[] utf8(String value) {
    return value.getBytes(StandardCharsets.UTF_8);
  }

  /**
   * Multi-partition Top-K segment over {@code (pk int PRIMARY KEY, title text, embedding
   * vector<float, dims>)}, whose rows are emitted in {@code pksInScoreOrder}.
   */
  private static TrieRows annTopKRows(int dims, int[] pksInScoreOrder) {
    RawType intType = RawType.PRIMITIVES.get(ProtocolConstants.DataType.INT);
    TrieLayoutDescriptor layout =
        new TrieLayoutDescriptor(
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
                    -1,
                    TrieLayoutDescriptor.COMPLEX_NONE,
                    null),
                new TrieLayoutDescriptor.ProjectionSlot(
                    TrieLayoutDescriptor.SOURCE_REGULAR_SIMPLE,
                    -1,
                    TrieLayoutDescriptor.COMPLEX_NONE,
                    null)));

    List<byte[]> keysInTrieOrder = new ArrayList<>();
    List<OnDiskTrieImmediateWriter.Entry> live = new ArrayList<>();
    for (int pk : pksInScoreOrder) {
      byte[] dk =
          ByteComparableEncoder.encodeMurmur3DecoratedKey(ByteBuffer.allocate(4).putInt(0, pk));
      keysInTrieOrder.add(dk);
      byte[] rowKey = concat(dk, new byte[] {(byte) ByteComparableCodec.TERMINATOR});
      live.add(new OnDiskTrieImmediateWriter.Entry(dk, new byte[] {6}));
      live.add(new OnDiskTrieImmediateWriter.Entry(rowKey, new byte[] {8}));
      live.add(
          new OnDiskTrieImmediateWriter.Entry(
              concat(rowKey, ByteComparableEncoder.encodeUnsignedVarInt(0)),
              cellPayload(("title-" + pk).getBytes(StandardCharsets.UTF_8))));
      live.add(
          new OnDiskTrieImmediateWriter.Entry(
              concat(rowKey, ByteComparableEncoder.encodeUnsignedVarInt(1)),
              cellPayload(vectorBytes(dims, pk))));
    }
    live.sort((a, b) -> compareUnsigned(a.key, b.key));
    keysInTrieOrder.sort(TrieProtocolCodecAndCursorTest::compareUnsigned);
    byte[] trieBytes = OnDiskTrieImmediateWriter.write(live);

    int[] rowOrder = new int[pksInScoreOrder.length];
    for (int i = 0; i < pksInScoreOrder.length; i++) {
      byte[] dk =
          ByteComparableEncoder.encodeMurmur3DecoratedKey(
              ByteBuffer.allocate(4).putInt(0, pksInScoreOrder[i]));
      for (int j = 0; j < keysInTrieOrder.size(); j++) {
        if (Arrays.equals(keysInTrieOrder.get(j), dk)) {
          rowOrder[i] = j;
        }
      }
    }

    TrieRows.Segment seg =
        new TrieRows.Segment(
            TrieRows.SEGMENT_FLAG_HAS_ROW_ORDER, pksInScoreOrder.length, null, trieBytes, rowOrder);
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

  private static TrieLayoutDescriptor.ProjectionSlot slot(byte sourceKind, int index) {
    return new TrieLayoutDescriptor.ProjectionSlot(
        sourceKind, index, TrieLayoutDescriptor.COMPLEX_NONE, null);
  }

  /** Encodes and decodes a layout over {@code (pk int, ck int)} projecting {@code slot}. */
  private static TrieLayoutDescriptor decodeLayout(TrieLayoutDescriptor.ProjectionSlot slot) {
    TrieLayoutDescriptor layout =
        new TrieLayoutDescriptor(
            TrieLayoutDescriptor.PARTITIONER_MURMUR3,
            Collections.singletonList(INT_TYPE),
            Collections.singletonList(
                new TrieLayoutDescriptor.ClusteringComponent(INT_TYPE, false)),
            Collections.singletonList(slot));
    ByteBufPrimitiveCodec prim = new ByteBufPrimitiveCodec(UnpooledByteBufAllocator.DEFAULT);
    ByteBuf buf = prim.allocate(layout.encodedSize(ProtocolConstants.Version.V5));
    try {
      layout.encode(buf, prim, ProtocolConstants.Version.V5);
      return TrieLayoutDescriptor.decode(buf, prim, ProtocolConstants.Version.V5);
    } finally {
      buf.release();
    }
  }

  /**
   * Single-partition segment over {@code (pk int, ck int, s int static, v int, w text)} holding
   * partition 7 with {@code s = 5} (static trie column 0) and row {@code ck = 1, v = 10, w = 'x'}
   * (regular trie columns 0 and 1). {@code staticMap} and {@code regularMap} hold the trie column
   * ids and result slots of an explicit remap, or are null for identity mapping.
   */
  private static TrieRows mappingRows(
      List<TrieLayoutDescriptor.ProjectionSlot> slots,
      List<String> names,
      int[][] staticMap,
      int[][] regularMap) {
    TrieLayoutDescriptor layout =
        new TrieLayoutDescriptor(
            TrieLayoutDescriptor.PARTITIONER_MURMUR3,
            Collections.singletonList(INT_TYPE),
            Collections.singletonList(
                new TrieLayoutDescriptor.ClusteringComponent(INT_TYPE, false)),
            slots);
    byte[] staticPrefix = new byte[] {(byte) ByteComparableCodec.EXCLUDED};
    byte[] ckKey =
        ByteComparableEncoder.encodeClustering(
            layout.clusteringComponents,
            Collections.singletonList(ByteBuffer.allocate(4).putInt(0, 1)));
    List<OnDiskTrieImmediateWriter.Entry> live = new ArrayList<>();
    live.add(new OnDiskTrieImmediateWriter.Entry(new byte[0], new byte[] {6}));
    live.add(new OnDiskTrieImmediateWriter.Entry(staticPrefix, new byte[] {8}));
    live.add(
        new OnDiskTrieImmediateWriter.Entry(
            concat(staticPrefix, ByteComparableEncoder.encodeUnsignedVarInt(0)),
            cellPayload(ByteBuffer.allocate(4).putInt(0, 5).array())));
    live.add(new OnDiskTrieImmediateWriter.Entry(ckKey, new byte[] {8}));
    live.add(
        new OnDiskTrieImmediateWriter.Entry(
            concat(ckKey, ByteComparableEncoder.encodeUnsignedVarInt(0)),
            cellPayload(ByteBuffer.allocate(4).putInt(0, 10).array())));
    live.add(
        new OnDiskTrieImmediateWriter.Entry(
            concat(ckKey, ByteComparableEncoder.encodeUnsignedVarInt(1)),
            cellPayload("x".getBytes(StandardCharsets.UTF_8))));
    live.sort((a, b) -> compareUnsigned(a.key, b.key));
    byte[] trieBytes = OnDiskTrieImmediateWriter.write(live);

    TrieRows.Segment segment;
    if (staticMap == null) {
      segment =
          new TrieRows.Segment(
              TrieRows.SEGMENT_FLAG_SINGLE_PARTITION,
              1,
              ByteBuffer.allocate(4).putInt(0, 7),
              trieBytes,
              null);
    } else {
      segment =
          new TrieRows.Segment(
              (byte)
                  (TrieRows.SEGMENT_FLAG_SINGLE_PARTITION | TrieRows.SEGMENT_FLAG_HAS_COLUMN_REMAP),
              1,
              ByteBuffer.allocate(4).putInt(0, 7),
              staticMap[0],
              staticMap[1],
              regularMap[0],
              regularMap[1],
              trieBytes,
              null);
    }
    List<ColumnSpec> specs = new ArrayList<>();
    for (int i = 0; i < names.size(); i++) {
      specs.add(new ColumnSpec("ks", "t", names.get(i), i, typeOf(names.get(i))));
    }
    return new TrieRows(
        new RowsMetadata(specs, null, null, null), layout, Collections.singletonList(segment));
  }

  private static RawType typeOf(String column) {
    return column.equals("w") ? TEXT_TYPE : INT_TYPE;
  }

  private static ColumnDefinitions definitions(
      List<TrieLayoutDescriptor.ProjectionSlot> slots, List<String> names) {
    List<ColumnDefinition> defs = new ArrayList<>();
    for (int i = 0; i < slots.size(); i++) {
      defs.add(
          new DefaultColumnDefinition(
              new ColumnSpec("ks", "t", names.get(i), i, typeOf(names.get(i))), null));
    }
    return DefaultColumnDefinitions.valueOf(defs);
  }

  private static Row singleRow(TrieRows rows) {
    List<ColumnDefinition> defs = new ArrayList<>();
    for (ColumnSpec spec : rows.metadata.columnSpecs) {
      defs.add(new DefaultColumnDefinition(spec, null));
    }
    CountingIterator<Row> it =
        rows.rowIterator(rows.layout, DefaultColumnDefinitions.valueOf(defs), null);
    Row row = it.next();
    assertThat(it.hasNext()).isFalse();
    return row;
  }

  private static String text(ByteBuffer bytes) {
    return StandardCharsets.UTF_8.decode(bytes.duplicate()).toString();
  }

  /** Returns the bytes of {@code encoded} that follow {@code metadata}, with no layout. */
  private static byte[] segmentBytes(byte[] encoded, RowsMetadata metadata) {
    return Arrays.copyOfRange(
        encoded, metadata.encodedSize(false, ProtocolConstants.Version.V5), encoded.length);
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
    ByteArrayOutputStream out = new ByteArrayOutputStream(1 + value.length);
    out.write(0x40); // TYPE_CELL without flags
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
