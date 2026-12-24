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
import com.datastax.oss.driver.api.core.type.codec.TypeCodec;
import com.datastax.oss.driver.api.core.type.codec.TypeCodecs;
import com.datastax.oss.driver.internal.core.cql.DefaultColumnDefinition;
import com.datastax.oss.driver.internal.core.cql.DefaultColumnDefinitions;
import com.datastax.oss.driver.internal.core.protocol.ByteBufPrimitiveCodec;
import com.datastax.oss.protocol.internal.ProtocolConstants;
import com.datastax.oss.protocol.internal.response.result.ColumnSpec;
import com.datastax.oss.protocol.internal.response.result.RawType;
import com.datastax.oss.protocol.internal.response.result.RowsMetadata;
import com.datastax.oss.protocol.internal.util.Bytes;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.buffer.UnpooledByteBufAllocator;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.Test;

/** Reads complex columns that are in one payload, and results as a server sends them. */
public class TrieRowsPackedCellsTest {

  private static final RawType INT = RawType.PRIMITIVES.get(ProtocolConstants.DataType.INT);
  private static final RawType BIGINT = RawType.PRIMITIVES.get(ProtocolConstants.DataType.BIGINT);
  private static final RawType FLOAT = RawType.PRIMITIVES.get(ProtocolConstants.DataType.FLOAT);
  private static final RawType SMALLINT =
      RawType.PRIMITIVES.get(ProtocolConstants.DataType.SMALLINT);
  private static final RawType TEXT = RawType.PRIMITIVES.get(ProtocolConstants.DataType.VARCHAR);
  private static final RawType TIMEUUID =
      RawType.PRIMITIVES.get(ProtocolConstants.DataType.TIMEUUID);

  private static final Column MAP =
      new Column(TrieLayoutDescriptor.COMPLEX_MAP, TEXT, new RawType.RawMap(TEXT, TEXT));
  private static final Column SET =
      new Column(TrieLayoutDescriptor.COMPLEX_SET, BIGINT, new RawType.RawSet(BIGINT));
  private static final Column TEXT_SET =
      new Column(TrieLayoutDescriptor.COMPLEX_SET, TEXT, new RawType.RawSet(TEXT));
  private static final Column LIST =
      new Column(TrieLayoutDescriptor.COMPLEX_LIST, TIMEUUID, new RawType.RawList(TEXT));
  private static final Column UDT = new Column(TrieLayoutDescriptor.COMPLEX_UDT, SMALLINT, udt());
  private static final Column SIMPLE = new Column(TrieLayoutDescriptor.COMPLEX_NONE, null, TEXT);

  private static final TypeCodec<Map<String, String>> MAP_CODEC =
      TypeCodecs.mapOf(TypeCodecs.TEXT, TypeCodecs.TEXT);

  private static final byte[] ROW = {0x24, 5};
  private static final byte[] STATIC_ROW = {ByteComparableCodec.EXCLUDED};

  private static final class Column {
    final byte complexKind;
    final RawType pathType;
    final RawType type;

    Column(byte complexKind, RawType pathType, RawType type) {
      this.complexKind = complexKind;
      this.pathType = pathType;
      this.type = type;
    }
  }

  @Test
  public void should_read_results_of_a_server_like_its_rows() throws Exception {
    JsonNode results;
    try (InputStream in = getClass().getResourceAsStream("/trie/trie-rows-golden-vectors.json")) {
      results = new ObjectMapper().readTree(in);
    }
    ByteBufPrimitiveCodec codec = new ByteBufPrimitiveCodec(UnpooledByteBufAllocator.DEFAULT);
    TrieRows.SubCodec trieRowsCodec = new TrieRows.SubCodec(ProtocolConstants.Version.V5);
    assertThat(results).isNotEmpty();
    for (JsonNode result : results) {
      String description = result.get("source").asText() + ": " + result.get("query").asText();
      ByteBuf body = Unpooled.wrappedBuffer(bytes(result.get("trie_rows").asText()));
      TrieRows trieRows;
      try {
        trieRows = (TrieRows) trieRowsCodec.decode(body, codec);
      } finally {
        body.release();
      }
      ColumnDefinitions definitions = definitions(trieRows.metadata);
      List<List<String>> rows = new ArrayList<>();
      trieRows
          .rowIterator(trieRows.layout, definitions, null)
          .forEachRemaining(
              row -> {
                List<String> values = new ArrayList<>();
                for (int i = 0; i < definitions.size(); i++) {
                  values.add(hex(row.getBytesUnsafe(i)));
                }
                rows.add(values);
              });
      List<List<String>> expected = new ArrayList<>();
      for (JsonNode row : result.get("rows")) {
        List<String> values = new ArrayList<>();
        row.forEach(value -> values.add(value.isNull() ? null : value.asText()));
        expected.add(values);
      }
      assertThat(rows).as(description).isEqualTo(expected);
    }
  }

  @Test
  public void should_read_packed_map() {
    assertThat(readMap("C0 04  01 61 01 78  02 62 63 02 79 7A"))
        .isEqualTo(mapOf("a", "x", "bc", "yz"));

    // keys of 2 bytes, values of 1 byte
    assertThat(readMap("DA 04  61 62 78  63 64 79")).isEqualTo(mapOf("ab", "x", "cd", "y"));
    // keys of 4 bytes and values of 16 bytes
    assertThat(readMap("E6 02  61 62 63 64" + repeat("7A", 16)))
        .isEqualTo(mapOf("abcd", repeat("z", 16)));

    // lengths that take two bytes
    assertThat(readMap("C0 02  80 C8" + repeat("61", 200) + "81 2C" + repeat("62", 300)))
        .isEqualTo(mapOf(repeat("a", 200), repeat("b", 300)));
  }

  @Test
  public void should_read_packed_set() {
    ByteBuffer set =
        read(SET, "E9 04  00 00 00 00 00 00 00 01  00 00 00 00 00 00 00 02").getBytesUnsafe(0);
    assertThat(TypeCodecs.setOf(TypeCodecs.BIGINT).decode(set, DefaultProtocolVersion.V5))
        .containsExactly(1L, 2L);

    // the only element is empty, and takes no space
    assertThat(
            TypeCodecs.setOf(TypeCodecs.TEXT)
                .decode(read(TEXT_SET, "C9 02").getBytesUnsafe(0), DefaultProtocolVersion.V5))
        .isEqualTo(new LinkedHashSet<>(Collections.singletonList("")));
  }

  @Test
  public void should_read_packed_list_in_the_order_of_its_cells() {
    UUID id1 = UUID.fromString("e0f5a1f0-c0de-11f1-8080-808080808080");
    UUID id2 = UUID.fromString("e0f5a1f1-c0de-11f1-8080-808080808080");
    String payload =
        "F0 06" + uuid(id1) + "03 6F 6E 65" + uuid(id2) + "00" + uuid(id2) + "02 74 77";
    assertThat(
            TypeCodecs.listOf(TypeCodecs.TEXT)
                .decode(read(LIST, payload).getBytesUnsafe(0), DefaultProtocolVersion.V5))
        .containsExactly("one", "", "tw");
  }

  @Test
  public void should_read_packed_udt() {
    // the field 1 is not set, and the field 2 is empty
    assertThat(hex(read(UDT, "D8 04  00 00 04 00 00 00 07  00 02 00").getBytesUnsafe(0)))
        .isEqualTo("00000004" + "00000007" + "ffffffff" + "00000000");
    // a field that the type of the result does not have yet
    assertThat(hex(read(UDT, "DA 02  00 03 61").getBytesUnsafe(0)))
        .isEqualTo(repeat("ffffffff", 3) + "00000001" + "61");
    assertThatThrownBy(() -> read(UDT, "D2 02  00 61")).hasMessageContaining("UDT field index");
  }

  @Test
  public void should_read_packed_cells_with_times() {
    Map<String, String> expected = mapOf("a", "x", "b", "y", "c", "z");
    // a header for each cell: its own timestamp, the times of the row, expiring
    assertThat(readMap("92 06  44 80 C8 61 78  48 62 79  46 05 81 2C 07 63 7A"))
        .isEqualTo(expected);
    // the header of the first cell is for all: the times of the segment, of the row, others
    assertThat(readMap("92 06  50 61 78  62 79  63 7A")).isEqualTo(expected);
    assertThat(readMap("92 06  58 61 78  62 79  63 7A")).isEqualTo(expected);
    assertThat(readMap("92 06  54 FF 01 02 03 04 05 06 07 08 61 78  62 79  63 7A"))
        .isEqualTo(expected);
    assertThat(readMap("92 06  56 80 C8 05 81 2C 61 78  62 79  63 7A")).isEqualTo(expected);
    assertThat(readMap("92 06  52 61 78  62 79  63 7A")).isEqualTo(expected);
    // only the header of the first cell can be for all
    assertRejected("92 06  48 61 78  58 62 79  63 7A", "Common header after the first packed cell");
  }

  @Test
  public void should_read_packed_and_other_columns_of_the_same_row() {
    for (boolean isReversed : new boolean[] {false, true}) {
      List<OnDiskTrieImmediateWriter.Entry> entries = new ArrayList<>();
      entries.add(entry(new byte[0], new byte[] {6}));
      entries.add(entry(STATIC_ROW, ROW));
      entries.add(entry(concat(STATIC_ROW, columnPath(0)), bytes("C0 02 01 73 01 74")));
      for (int ck = 1; ck <= 2; ck++) {
        byte[] row = clustering(ck);
        entries.add(entry(row, ROW));
        // a simple column, a packed map, a map in leaves, and a packed set
        entries.add(entry(concat(row, columnPath(0)), bytes("48 76 3" + ck)));
        entries.add(entry(concat(row, columnPath(1)), bytes("C0 04 01 61 01 3" + ck + "01 62 00")));
        entries.add(entry(concat(row, columnPath(2)), new byte[] {5}));
        for (String key : new String[] {"", "k", "l"}) {
          byte[] path =
              ByteComparableEncoder.encodeCellPath(TEXT, TypeCodecs.TEXT.encode(key, null));
          entries.add(entry(concat(row, columnPath(2), path), bytes("48 77 3" + ck)));
        }
        entries.add(entry(concat(row, columnPath(3)), bytes("E9 02 00 00 00 00 00 00 00 0" + ck)));
      }

      List<Row> rows =
          read(Arrays.asList(MAP, SIMPLE, MAP, MAP, SET), true, entries, isReversed, 2);
      for (int i = 0; i < 2; i++) {
        int ck = isReversed ? 2 - i : i + 1;
        Row row = rows.get(i);
        assertThat(decodeMap(row.getBytesUnsafe(0))).isEqualTo(mapOf("s", "t"));
        assertThat(TypeCodecs.TEXT.decode(row.getBytesUnsafe(1), DefaultProtocolVersion.V5))
            .isEqualTo("v" + ck);
        assertThat(decodeMap(row.getBytesUnsafe(2)))
            .containsExactly(entryOf("a", "" + ck), entryOf("b", ""));
        assertThat(decodeMap(row.getBytesUnsafe(3)))
            .containsExactly(entryOf("", "w" + ck), entryOf("k", "w" + ck), entryOf("l", "w" + ck));
        assertThat(hex(row.getBytesUnsafe(4)))
            .isEqualTo("00000001" + "00000008" + "000000000000000" + ck);
      }
    }
  }

  @Test
  public void should_read_leaves_with_an_empty_key() {
    for (boolean isMap : new boolean[] {true, false}) {
      Column column =
          isMap
              ? new Column(TrieLayoutDescriptor.COMPLEX_MAP, INT, new RawType.RawMap(INT, TEXT))
              : new Column(TrieLayoutDescriptor.COMPLEX_SET, INT, new RawType.RawSet(INT));
      // the path of the empty key is 3E 38
      ByteBuffer value = readLeaves(column, isMap ? "48 61" : "48", "3E 38", "40 80 00 00 07 38");
      assertThat(hex(value))
          .isEqualTo(
              isMap
                  ? "00000002" + "00000000" + "0000000161" + "0000000400000007" + "0000000161"
                  : "00000002" + "00000000" + "0000000400000007");
    }
  }

  @Test
  public void should_reject_field_indexes_of_other_lengths() {
    assertThat(hex(readLeaves(UDT, "48 61", "40 80 01 38")))
        .isEqualTo("ffffffff" + "0000000161" + "ffffffff");
    assertThatThrownBy(() -> readLeaves(UDT, "48 61", "3E 38"))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("UDT field index of 0 bytes");
  }

  /** Reads a column whose cells are all {@code cell}, each in a leaf at one of the paths. */
  private static ByteBuffer readLeaves(Column column, String cell, String... paths) {
    byte[] row = clustering(1);
    List<OnDiskTrieImmediateWriter.Entry> entries = new ArrayList<>();
    entries.add(entry(new byte[0], new byte[] {6}));
    entries.add(entry(row, ROW));
    entries.add(entry(concat(row, columnPath(0)), new byte[] {5}));
    for (String path : paths) {
      entries.add(entry(concat(row, columnPath(0), bytes(path)), bytes(cell)));
    }
    return read(Collections.singletonList(column), false, entries, false, 1)
        .get(0)
        .getBytesUnsafe(0);
  }

  @Test
  public void should_read_leaves_of_a_map_with_float_keys() {
    Column floats =
        new Column(TrieLayoutDescriptor.COMPLEX_MAP, FLOAT, new RawType.RawMap(FLOAT, INT));
    byte[] row = clustering(1);
    List<OnDiskTrieImmediateWriter.Entry> entries = new ArrayList<>();
    entries.add(entry(new byte[0], new byte[] {6}));
    entries.add(entry(row, ROW));
    entries.add(entry(concat(row, columnPath(0)), new byte[] {5}));
    for (float key : new float[] {-2.5f, 0f, 1.5f}) {
      byte[] path = ByteComparableEncoder.encodeCellPath(FLOAT, TypeCodecs.FLOAT.encode(key, null));
      entries.add(entry(concat(row, columnPath(0), path), bytes("48 00 00 00 07")));
    }
    ByteBuffer value =
        read(Collections.singletonList(floats), false, entries, false, 1).get(0).getBytesUnsafe(0);
    assertThat(
            TypeCodecs.mapOf(TypeCodecs.FLOAT, TypeCodecs.INT)
                .decode(value, DefaultProtocolVersion.V5)
                .keySet())
        .containsExactly(-2.5f, 0f, 1.5f);
  }

  @Test
  public void should_read_an_empty_value_at_the_start_of_the_trie() {
    // the first leaf that is written leaves out its header, and has nothing else
    byte[] row = clustering(1);
    List<OnDiskTrieImmediateWriter.Entry> entries =
        Arrays.asList(
            entry(new byte[0], new byte[] {6}),
            entry(row, ROW),
            entry(concat(row, columnPath(0)), bytes("48")),
            entry(concat(row, columnPath(1)), bytes("48 61")));
    byte[] trie = OnDiskTrieImmediateWriter.write(entries);
    assertThat(trie[0]).isEqualTo((byte) 0x10);
    Row result = read(Arrays.asList(SIMPLE, SIMPLE), false, entries, false, 1).get(0);
    assertThat(result.getBytesUnsafe(0)).isEqualTo(ByteBuffer.allocate(0));
    assertThat(hex(result.getBytesUnsafe(1))).isEqualTo("61");
  }

  @Test
  public void should_reject_malformed_packed_cells() {
    for (Column column : Arrays.asList(MAP, SET, LIST, UDT)) {
      for (String payload : new String[] {"C0 00", "80 00", "C0 00 FF"}) {
        assertRejected(column, payload, "Invalid number of packed cells: 0");
      }
    }
    assertRejected("C0 05 01 61 01 78 01 62 01 79", "Deletion");
    assertRejected("80 02 41 01 61 01 78", "Invalid header of a packed cell: 0x41");
    assertRejected("80 02 20 01 61 01 78", "Invalid header of a packed cell: 0x20");
    assertRejected("80 02", "Invalid header of a packed cell");
    assertRejected("80 02 46 01 02", "Unexpected end of buffer");
    assertRejected("C7 02 01 61", "Invalid length code");
    assertRejected("F8 02 01 61", "Invalid length code");
    assertRejected("C9 7E", "Invalid number of packed cells");
    assertRejected("C0 FF FF FF FF FF FF FF FF FE", "Invalid number of packed cells");
    assertRejected("C0", "Unexpected end of buffer");
    assertRejected("C0 02 05 61", "Truncated packed cell");
    assertRejected("C0 02 01 61 05 78", "Truncated packed cell");
    assertRejected("C0 02 01 61 01 78 00", "1 bytes after the last packed cell");
    assertThatThrownBy(() -> read(SIMPLE, "C0 02 01 61 01 78"))
        .hasMessageContaining("outside of a complex column");
  }

  @Test
  public void should_reject_malformed_packed_cells_of_columns_that_are_not_selected() {
    for (boolean isStatic : new boolean[] {true, false}) {
      for (boolean isReversed : new boolean[] {true, false}) {
        assertThat(readWithOtherColumn(isStatic, isReversed, "C0 02 01 61 01 78")).isEqualTo("v");
        for (String payload : new String[] {"C0 00", "C0 02 01 61", "C0 02 01 61 01 78 00"}) {
          assertThatThrownBy(() -> readWithOtherColumn(isStatic, isReversed, payload))
              .as(payload)
              .isInstanceOf(IllegalArgumentException.class);
        }
      }
    }
  }

  /** Reads a column of a row in a trie that also has the payload of a column of no slot. */
  private static String readWithOtherColumn(boolean isStatic, boolean isReversed, String payload) {
    byte[] row = clustering(1);
    List<OnDiskTrieImmediateWriter.Entry> entries = new ArrayList<>();
    entries.add(entry(new byte[0], new byte[] {6}));
    entries.add(entry(STATIC_ROW, ROW));
    entries.add(entry(row, ROW));
    entries.add(entry(concat(row, columnPath(0)), bytes("48 76")));
    entries.add(entry(concat(isStatic ? STATIC_ROW : row, columnPath(1)), bytes(payload)));
    ByteBuffer value =
        read(Collections.singletonList(SIMPLE), false, entries, isReversed, 1)
            .get(0)
            .getBytesUnsafe(0);
    return TypeCodecs.TEXT.decode(value, DefaultProtocolVersion.V5);
  }

  @Test
  public void should_reject_cells_below_packed_cells() {
    byte[] row = clustering(1);
    byte[] path = ByteComparableEncoder.encodeCellPath(TEXT, TypeCodecs.TEXT.encode("b", null));
    // the second column is not selected
    for (int column = 0; column < 2; column++) {
      byte[] columnKey = concat(row, columnPath(column));
      List<OnDiskTrieImmediateWriter.Entry> entries =
          Arrays.asList(
              entry(new byte[0], new byte[] {6}),
              entry(row, ROW),
              entry(columnKey, bytes("C0 02 01 61 01 78")),
              entry(concat(columnKey, path), bytes("48 79")));
      assertThatThrownBy(() -> read(Collections.singletonList(MAP), false, entries, false, 1))
          .isInstanceOf(IllegalArgumentException.class)
          .hasMessageContaining("Children below packed cells");
    }
  }

  @Test
  public void should_return_a_row_for_a_reversed_partition_with_only_an_unselected_static_row() {
    for (String payload : new String[] {"48 73", "C0 02 01 61 01 78"}) {
      List<OnDiskTrieImmediateWriter.Entry> entries =
          Arrays.asList(
              entry(new byte[0], new byte[] {6}),
              entry(STATIC_ROW, ROW),
              entry(concat(STATIC_ROW, columnPath(0)), bytes(payload)));
      for (boolean isReversed : new boolean[] {true, false}) {
        List<Row> rows = read(Collections.singletonList(SIMPLE), false, entries, isReversed, 1);
        assertThat(rows).hasSize(1);
        assertThat(rows.get(0).getBytesUnsafe(0)).isNull();
      }
    }
  }

  private static void assertRejected(String payload, String message) {
    assertRejected(MAP, payload, message);
  }

  private static void assertRejected(Column column, String payload, String message) {
    assertThatThrownBy(() -> read(column, payload))
        .as(payload)
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining(message);
  }

  private static Map<String, String> readMap(String payload) {
    return decodeMap(read(MAP, payload).getBytesUnsafe(0));
  }

  private static Map<String, String> decodeMap(ByteBuffer bytes) {
    return MAP_CODEC.decode(bytes, DefaultProtocolVersion.V5);
  }

  /** Reads a row whose only column has the given payload. */
  private static Row read(Column column, String payload) {
    byte[] row = clustering(1);
    List<OnDiskTrieImmediateWriter.Entry> entries =
        Arrays.asList(
            entry(new byte[0], new byte[] {6}),
            entry(row, ROW),
            entry(concat(row, columnPath(0)), bytes(payload)));
    return read(Collections.singletonList(column), false, entries, false, 1).get(0);
  }

  /** Reads a partition of a table with an int clustering, of which {@code columns} are selected. */
  private static List<Row> read(
      List<Column> columns,
      boolean isFirstStatic,
      List<OnDiskTrieImmediateWriter.Entry> entries,
      boolean isReversed,
      int rowCount) {
    List<TrieLayoutDescriptor.ProjectionSlot> slots = new ArrayList<>();
    List<ColumnSpec> specs = new ArrayList<>();
    for (Column column : columns) {
      boolean isStatic = isFirstStatic && slots.isEmpty();
      boolean isComplex = column.complexKind != TrieLayoutDescriptor.COMPLEX_NONE;
      byte source =
          isStatic
              ? TrieLayoutDescriptor.SOURCE_STATIC_COMPLEX
              : isComplex
                  ? TrieLayoutDescriptor.SOURCE_REGULAR_COMPLEX
                  : TrieLayoutDescriptor.SOURCE_REGULAR_SIMPLE;
      specs.add(new ColumnSpec("ks", "t", "c" + slots.size(), slots.size(), column.type));
      slots.add(
          new TrieLayoutDescriptor.ProjectionSlot(source, -1, column.complexKind, column.pathType));
    }
    TrieLayoutDescriptor layout =
        new TrieLayoutDescriptor(
            TrieLayoutDescriptor.PARTITIONER_MURMUR3,
            Collections.singletonList(INT),
            Collections.singletonList(new TrieLayoutDescriptor.ClusteringComponent(INT, false)),
            slots);
    int flags =
        TrieRows.SEGMENT_FLAG_SINGLE_PARTITION
            | (isReversed ? TrieRows.SEGMENT_FLAG_REVERSED : 0)
            | (isFirstStatic ? TrieRows.SEGMENT_FLAG_HAS_STATIC_ROW : 0);
    TrieRows.Segment segment =
        new TrieRows.Segment(
            (byte) flags,
            rowCount,
            ByteBuffer.allocate(4),
            OnDiskTrieImmediateWriter.write(entries, isReversed),
            null);
    RowsMetadata metadata = new RowsMetadata(specs, null, null, null);
    List<Row> rows = new ArrayList<>();
    new TrieRows(metadata, layout, Collections.singletonList(segment))
        .rowIterator(layout, definitions(metadata), null)
        .forEachRemaining(rows::add);
    return rows;
  }

  private static ColumnDefinitions definitions(RowsMetadata metadata) {
    List<ColumnDefinition> definitions = new ArrayList<>();
    for (ColumnSpec spec : metadata.columnSpecs) {
      definitions.add(new DefaultColumnDefinition(spec, null));
    }
    return DefaultColumnDefinitions.valueOf(definitions);
  }

  private static RawType udt() {
    Map<String, RawType> fields = new LinkedHashMap<>();
    fields.put("a", INT);
    fields.put("b", TEXT);
    fields.put("c", TEXT);
    return new RawType.RawUdt("ks", "u", fields);
  }

  private static OnDiskTrieImmediateWriter.Entry entry(byte[] key, byte[] payload) {
    return new OnDiskTrieImmediateWriter.Entry(key, payload);
  }

  private static byte[] clustering(int ck) {
    return ByteComparableEncoder.encodeClustering(
        Collections.singletonList(new TrieLayoutDescriptor.ClusteringComponent(INT, false)),
        Collections.singletonList(ByteBuffer.allocate(4).putInt(0, ck)));
  }

  private static byte[] columnPath(int column) {
    return ByteComparableEncoder.encodeUnsignedVarInt(column);
  }

  private static String uuid(UUID id) {
    return hex(TypeCodecs.UUID.encode(id, DefaultProtocolVersion.V5));
  }

  private static Map<String, String> mapOf(String... keysAndValues) {
    Map<String, String> map = new LinkedHashMap<>();
    for (int i = 0; i < keysAndValues.length; i += 2) {
      map.put(keysAndValues[i], keysAndValues[i + 1]);
    }
    return map;
  }

  private static Map.Entry<String, String> entryOf(String key, String value) {
    return mapOf(key, value).entrySet().iterator().next();
  }

  private static String repeat(String s, int count) {
    return String.join("", Collections.nCopies(count, s));
  }

  private static byte[] bytes(String hex) {
    return Bytes.getArray(Bytes.fromHexString("0x" + hex.replace(" ", "")));
  }

  private static String hex(ByteBuffer bytes) {
    return bytes == null ? null : Bytes.toHexString(bytes).substring(2);
  }

  private static byte[] concat(byte[]... parts) {
    ByteBuffer all = ByteBuffer.allocate(1024);
    for (byte[] part : parts) {
      all.put(part);
    }
    return Arrays.copyOf(all.array(), all.position());
  }
}
