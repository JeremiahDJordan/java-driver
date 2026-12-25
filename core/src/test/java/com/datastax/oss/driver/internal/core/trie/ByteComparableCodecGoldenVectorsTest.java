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

import com.datastax.oss.protocol.internal.ProtocolConstants;
import com.datastax.oss.protocol.internal.response.result.RawType;
import com.datastax.oss.protocol.internal.util.Bytes;
import java.io.BufferedReader;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.junit.Test;

/**
 * Verifies {@link ByteComparableCodec} bit-for-bit against Cassandra's server-generated {@code
 * OSS50} golden byte vectors.
 */
public class ByteComparableCodecGoldenVectorsTest {

  private static final String GOLDEN_RESOURCE = "/trie/oss50-golden-vectors.json";

  private static final Pattern VECTOR_LINE =
      Pattern.compile(
          "\\{\"category\": \"([^\"]+)\", \"type\": \"([^\"]+)\", \"label\": \"([^\"]+)\", \"cql_hex\": \"([^\"]*)\", \"oss50_hex\": \"([^\"]*)\"}");

  @Test
  public void should_match_all_cassandra_oss50_golden_vectors() throws Exception {
    List<String> lines = new ArrayList<>();
    try (InputStream is = getClass().getResourceAsStream(GOLDEN_RESOURCE)) {
      assertThat(is).as("Golden vectors resource %s must exist", GOLDEN_RESOURCE).isNotNull();
      try (BufferedReader reader =
          new BufferedReader(new InputStreamReader(is, StandardCharsets.UTF_8))) {
        String line;
        while ((line = reader.readLine()) != null) {
          lines.add(line);
        }
      }
    }
    int checked = 0;

    for (String line : lines) {
      Matcher m = VECTOR_LINE.matcher(line);
      if (!m.find()) {
        continue;
      }
      String category = m.group(1);
      String typeName = m.group(2);
      String label = m.group(3);
      byte[] cqlBytes = hexToBytes(m.group(4));
      byte[] expectedOss50 = hexToBytes(m.group(5));

      if ("scalar".equals(category)) {
        if (typeName.startsWith("reversed<")) {
          String inner = typeName.substring("reversed<".length(), typeName.length() - 1);
          RawType base = resolveRawType(inner);
          byte[] forward = ByteComparableEncoder.encodeType(base, ByteBuffer.wrap(cqlBytes));
          byte[] reversed = invertBytes(forward);
          assertThat(reversed).as("encode %s/%s", typeName, label).isEqualTo(expectedOss50);

          ByteComparableCodec.Peekable p =
              new ByteComparableCodec.Peekable(expectedOss50, 0, expectedOss50.length);
          p.setReversed(true);
          ByteBuffer decoded = ByteComparableCodec.readType(base, p);
          assertThat(p.remaining()).isZero();
          assertCqlEquivalent(inner, cqlBytes, Bytes.getArray(decoded), label);
          checked++;
        } else if ("composite_pk(int,text)".equals(typeName)) {
          // CompositeType OSS50 encoding is tested via DecoratedKey below; skip internal
          // CompositeType multi-encoding here.
          continue;
        } else {
          RawType rt = resolveRawType(typeName);
          byte[] actualOss50 = ByteComparableEncoder.encodeType(rt, ByteBuffer.wrap(cqlBytes));
          assertThat(actualOss50).as("encode %s/%s", typeName, label).isEqualTo(expectedOss50);

          ByteComparableCodec.Peekable p =
              new ByteComparableCodec.Peekable(expectedOss50, 0, expectedOss50.length);
          ByteBuffer decoded = ByteComparableCodec.readType(rt, p);
          assertThat(p.remaining()).as("remaining bytes %s/%s", typeName, label).isZero();
          assertCqlEquivalent(typeName, cqlBytes, Bytes.getArray(decoded), label);
          checked++;
        }
      } else if ("decorated_key".equals(category)) {
        if ("murmur3".equals(typeName)) {
          byte[] actual =
              ByteComparableEncoder.encodeMurmur3DecoratedKey(ByteBuffer.wrap(cqlBytes));
          assertThat(actual).as("encode decorated_key %s", label).isEqualTo(expectedOss50);
          ByteComparableCodec.Peekable p =
              new ByteComparableCodec.Peekable(expectedOss50, 0, expectedOss50.length);
          ByteBuffer decodedPk =
              ByteComparableCodec.decodeDecoratedKeyRawPk(
                  TrieLayoutDescriptor.PARTITIONER_MURMUR3, p);
          assertThat(p.remaining()).isZero();
          assertThat(Bytes.getArray(decodedPk))
              .as("decode murmur3 decorated_key %s", label)
              .isEqualTo(cqlBytes);
          checked++;
        } else if ("byte_ordered".equals(typeName)) {
          ByteComparableCodec.Peekable p =
              new ByteComparableCodec.Peekable(expectedOss50, 0, expectedOss50.length);
          ByteBuffer decodedPk =
              ByteComparableCodec.decodeDecoratedKeyRawPk(
                  TrieLayoutDescriptor.PARTITIONER_BYTE_ORDERED, p);
          assertThat(p.remaining()).isZero();
          assertThat(Bytes.getArray(decodedPk))
              .as("decode byte_ordered decorated_key %s", label)
              .isEqualTo(cqlBytes);
          checked++;
        } else if ("random".equals(typeName)) {
          ByteComparableCodec.Peekable p =
              new ByteComparableCodec.Peekable(expectedOss50, 0, expectedOss50.length);
          ByteBuffer decodedPk =
              ByteComparableCodec.decodeDecoratedKeyRawPk(
                  TrieLayoutDescriptor.PARTITIONER_RANDOM, p);
          assertThat(p.remaining()).isZero();
          assertThat(Bytes.getArray(decodedPk))
              .as("decode random decorated_key %s", label)
              .isEqualTo(cqlBytes);
          checked++;
        }
      } else if ("clustering".equals(category) && "int_asc_text_desc".equals(typeName)) {
        List<TrieLayoutDescriptor.ClusteringComponent> comps =
            Arrays.asList(
                new TrieLayoutDescriptor.ClusteringComponent(
                    RawType.PRIMITIVES.get(ProtocolConstants.DataType.INT), false),
                new TrieLayoutDescriptor.ClusteringComponent(
                    RawType.PRIMITIVES.get(ProtocolConstants.DataType.VARCHAR), true));
        ByteComparableCodec.Peekable p =
            new ByteComparableCodec.Peekable(expectedOss50, 0, expectedOss50.length);
        ByteBuffer[] decoded = new ByteBuffer[2];
        ByteComparableCodec.decodeClustering(comps, p, 0, decoded, new int[2]);
        assertThat(p.remaining()).isZero();
        byte[] reencoded = ByteComparableEncoder.encodeClustering(comps, Arrays.asList(decoded));
        assertThat(reencoded).as("reencode clustering %s", label).isEqualTo(expectedOss50);
        checked++;
      }
    }

    assertThat(checked)
        .as("Expected >= 120 verified Cassandra OSS50 golden vectors")
        .isGreaterThanOrEqualTo(120);
  }

  @Test
  public void should_read_empty_cell_paths() {
    for (int id :
        new int[] {
          ProtocolConstants.DataType.INT,
          ProtocolConstants.DataType.BIGINT,
          ProtocolConstants.DataType.SMALLINT,
          ProtocolConstants.DataType.BOOLEAN,
          ProtocolConstants.DataType.UUID,
          ProtocolConstants.DataType.TIMESTAMP
        }) {
      RawType type = RawType.PRIMITIVES.get(id);
      byte[] encoded = ByteComparableEncoder.encodeCellPath(type, ByteBuffer.allocate(0));
      assertThat(encoded).containsExactly(0x3E, 0x38);
      for (int separator : new int[] {0x3E, 0x3F}) {
        assertThat(decodeCellPath(type, separator, 0x38).remaining()).isZero();
      }
    }
    // types that have an empty form
    for (int id : new int[] {ProtocolConstants.DataType.VARCHAR, ProtocolConstants.DataType.INET}) {
      assertThat(decodeCellPath(RawType.PRIMITIVES.get(id), 0x40, 0x00, 0x38).remaining()).isZero();
    }
    RawType intType = RawType.PRIMITIVES.get(ProtocolConstants.DataType.INT);
    assertThatThrownBy(() -> decodeCellPath(intType, 0x20, 0x38))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> decodeCellPath(intType, 0x3E))
        .isInstanceOf(IllegalArgumentException.class);
  }

  private static ByteBuffer decodeCellPath(RawType type, int... encoded) {
    byte[] bytes = new byte[encoded.length];
    for (int i = 0; i < encoded.length; i++) {
      bytes[i] = (byte) encoded[i];
    }
    return ByteComparableCodec.decodeCellPath(
        type, new ByteComparableCodec.Peekable(bytes, 0, bytes.length));
  }

  private static void assertCqlEquivalent(
      String typeName, byte[] expectedCql, byte[] actualCql, String label) {
    if ("decimal".equals(typeName)) {
      BigDecimal exp = decodeBigDecimal(expectedCql);
      BigDecimal act = decodeBigDecimal(actualCql);
      assertThat(act.compareTo(exp)).as("decimal compare %s", label).isZero();
      return;
    }
    if ("frozen<tuple<int,text>>".equals(typeName) && "t1_trailing_null".equals(label)) {
      // Trailing nulls are stripped in OSS50 tuple encoding and omitted on decode.
      assertThat(actualCql).isEqualTo(Arrays.copyOf(expectedCql, 8));
      return;
    }
    assertThat(actualCql).as("decode %s/%s", typeName, label).isEqualTo(expectedCql);
  }

  private static BigDecimal decodeBigDecimal(byte[] b) {
    int scale =
        ((b[0] & 0xFF) << 24) | ((b[1] & 0xFF) << 16) | ((b[2] & 0xFF) << 8) | (b[3] & 0xFF);
    return new BigDecimal(new BigInteger(Arrays.copyOfRange(b, 4, b.length)), scale);
  }

  private static RawType resolveRawType(String name) {
    switch (name) {
      case "int":
        return RawType.PRIMITIVES.get(ProtocolConstants.DataType.INT);
      case "bigint":
        return RawType.PRIMITIVES.get(ProtocolConstants.DataType.BIGINT);
      case "smallint":
        return RawType.PRIMITIVES.get(ProtocolConstants.DataType.SMALLINT);
      case "tinyint":
        return RawType.PRIMITIVES.get(ProtocolConstants.DataType.TINYINT);
      case "varint":
        return RawType.PRIMITIVES.get(ProtocolConstants.DataType.VARINT);
      case "float":
        return RawType.PRIMITIVES.get(ProtocolConstants.DataType.FLOAT);
      case "double":
        return RawType.PRIMITIVES.get(ProtocolConstants.DataType.DOUBLE);
      case "decimal":
        return RawType.PRIMITIVES.get(ProtocolConstants.DataType.DECIMAL);
      case "text":
        return RawType.PRIMITIVES.get(ProtocolConstants.DataType.VARCHAR);
      case "ascii":
        return RawType.PRIMITIVES.get(ProtocolConstants.DataType.ASCII);
      case "blob":
        return RawType.PRIMITIVES.get(ProtocolConstants.DataType.BLOB);
      case "boolean":
        return RawType.PRIMITIVES.get(ProtocolConstants.DataType.BOOLEAN);
      case "uuid":
        return RawType.PRIMITIVES.get(ProtocolConstants.DataType.UUID);
      case "timeuuid":
        return RawType.PRIMITIVES.get(ProtocolConstants.DataType.TIMEUUID);
      case "timestamp":
        return RawType.PRIMITIVES.get(ProtocolConstants.DataType.TIMESTAMP);
      case "date":
        return RawType.PRIMITIVES.get(ProtocolConstants.DataType.DATE);
      case "time":
        return RawType.PRIMITIVES.get(ProtocolConstants.DataType.TIME);
      case "inet":
        return RawType.PRIMITIVES.get(ProtocolConstants.DataType.INET);
      case "duration":
        return RawType.PRIMITIVES.get(ProtocolConstants.DataType.DURATION);
      case "frozen<tuple<int,text>>":
        return new RawType.RawTuple(
            Arrays.asList(
                RawType.PRIMITIVES.get(ProtocolConstants.DataType.INT),
                RawType.PRIMITIVES.get(ProtocolConstants.DataType.VARCHAR)));
      case "frozen<udt<int,text>>":
        {
          Map<String, RawType> fields = new LinkedHashMap<>();
          fields.put("a", RawType.PRIMITIVES.get(ProtocolConstants.DataType.INT));
          fields.put("b", RawType.PRIMITIVES.get(ProtocolConstants.DataType.VARCHAR));
          return new RawType.RawUdt("ks", "my_udt", fields);
        }
      case "frozen<list<int>>":
        return new RawType.RawList(RawType.PRIMITIVES.get(ProtocolConstants.DataType.INT));
      case "frozen<set<text>>":
        return new RawType.RawSet(RawType.PRIMITIVES.get(ProtocolConstants.DataType.VARCHAR));
      case "frozen<map<text,int>>":
        return new RawType.RawMap(
            RawType.PRIMITIVES.get(ProtocolConstants.DataType.VARCHAR),
            RawType.PRIMITIVES.get(ProtocolConstants.DataType.INT));
      default:
        throw new IllegalArgumentException("Unknown golden vector type: " + name);
    }
  }

  private static byte[] invertBytes(byte[] src) {
    byte[] out = new byte[src.length];
    for (int i = 0; i < src.length; i++) {
      out[i] = (byte) (src[i] ^ 0xFF);
    }
    return out;
  }

  private static byte[] hexToBytes(String hex) {
    if (hex.isEmpty()) {
      return new byte[0];
    }
    int len = hex.length() / 2;
    byte[] out = new byte[len];
    for (int i = 0; i < len; i++) {
      out[i] = (byte) Integer.parseInt(hex.substring(i * 2, i * 2 + 2), 16);
    }
    return out;
  }
}
