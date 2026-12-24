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

import static com.datastax.oss.driver.internal.core.trie.ByteComparableCodec.ESCAPE;
import static com.datastax.oss.driver.internal.core.trie.ByteComparableCodec.ESCAPED_0_CONT;
import static com.datastax.oss.driver.internal.core.trie.ByteComparableCodec.ESCAPED_0_DONE;
import static com.datastax.oss.driver.internal.core.trie.ByteComparableCodec.NEXT_CLUSTERING_NULL;
import static com.datastax.oss.driver.internal.core.trie.ByteComparableCodec.NEXT_COMPONENT;
import static com.datastax.oss.driver.internal.core.trie.ByteComparableCodec.NEXT_COMPONENT_NULL;
import static com.datastax.oss.driver.internal.core.trie.ByteComparableCodec.NEXT_COMPONENT_NULL_REVERSED;
import static com.datastax.oss.driver.internal.core.trie.ByteComparableCodec.TERMINATOR;

import com.datastax.oss.driver.internal.core.metadata.token.Murmur3Token;
import com.datastax.oss.driver.internal.core.metadata.token.Murmur3TokenFactory;
import com.datastax.oss.protocol.internal.ProtocolConstants;
import com.datastax.oss.protocol.internal.response.result.RawType;
import java.io.ByteArrayOutputStream;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.math.RoundingMode;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/** Encodes what {@link ByteComparableCodec} decodes, as Cassandra does. */
public final class ByteComparableEncoder {

  private static final int NEGATIVE_DECIMAL_HEADER_MASK = 0x00;
  private static final int POSITIVE_DECIMAL_HEADER_MASK = 0x80;
  private static final int DECIMAL_EXPONENT_LENGTH_HEADER_MASK = 0x40;
  private static final int DECIMAL_LAST_BYTE = 0x00;
  private static final int VARINT_FULL_FORM_THRESHOLD = 7;

  private ByteComparableEncoder() {}

  /** Appender with optional bitwise inversion for reversed components. */
  private static final class Sink {
    final ByteArrayOutputStream out = new ByteArrayOutputStream(32);
    boolean reversed;

    void write(int b) {
      int v = b & 0xFF;
      out.write(reversed ? (v ^ 0xFF) : v);
    }

    byte[] toByteArray() {
      return out.toByteArray();
    }
  }

  public static byte[] encodeUnsignedVarInt(long value) {
    Sink sink = new Sink();
    writeUnsignedVarInt(value, sink);
    return sink.toByteArray();
  }

  private static void writeUnsignedVarInt(long value, Sink sink) {
    int bitsMinusOne = 63 - Long.numberOfLeadingZeros(value | 1L);
    int bytesMinusOne = bitsMinusOne / 7;
    int mask = -256 >> bytesMinusOne;
    int shift = bytesMinusOne * 8;
    sink.write((int) ((value >>> shift) | mask));
    for (shift -= 8; shift >= 0; shift -= 8) {
      sink.write((int) (value >>> shift));
    }
  }

  private static void writeSignedVarInt(long value, Sink sink) {
    long negativeMask = value >> 63;
    long v = value ^ negativeMask;
    int bits = 64 - Long.numberOfLeadingZeros(v | 1L);
    int bytes = bits / 7 + 1;
    if (bytes >= 9) {
      sink.write(negativeMask < 0 ? 0x00 : 0xFF);
      v |= 0x8000000000000000L;
      v ^= negativeMask;
      for (int shift = 56; shift >= 0; shift -= 8) {
        sink.write((int) (v >>> shift));
      }
    } else {
      long mask = (-0x100 >> bytes) & 0xFF;
      int shift = (bytes - 1) * 8;
      v = (v | (mask << shift)) ^ negativeMask;
      for (; shift >= 0; shift -= 8) {
        sink.write((int) (v >>> shift));
      }
    }
  }

  private static void writeEscapedBytes(byte[] src, int off, int len, Sink sink) {
    boolean escaped = false;
    for (int i = 0; i < len; i++) {
      int b = src[off + i] & 0xFF;
      if (!escaped) {
        if (b == ESCAPE) {
          escaped = true;
        }
        sink.write(b);
      } else {
        if (b == ESCAPE) {
          sink.write(ESCAPED_0_CONT);
        } else {
          sink.write(ESCAPED_0_DONE);
          escaped = false;
          sink.write(b);
        }
      }
    }
    if (escaped) {
      sink.write(ESCAPED_0_CONT);
    } else {
      sink.write(ESCAPE);
    }
  }

  public static byte[] encodeType(RawType type, ByteBuffer value) {
    Sink sink = new Sink();
    writeType(type, value, sink);
    return sink.toByteArray();
  }

  private static void writeType(RawType type, ByteBuffer value, Sink sink) {
    if (value == null || !value.hasRemaining()) {
      switch (type.id) {
        case ProtocolConstants.DataType.VARCHAR:
        case ProtocolConstants.DataType.ASCII:
        case ProtocolConstants.DataType.BLOB:
        case ProtocolConstants.DataType.INET:
        case ProtocolConstants.DataType.DURATION:
          writeEscapedBytes(new byte[0], 0, 0, sink);
          return;
        default:
          return;
      }
    }

    int pos = value.position();
    int len = value.remaining();
    byte[] bytes = new byte[len];
    value.duplicate().get(bytes);

    switch (type.id) {
      case ProtocolConstants.DataType.TINYINT:
        if (len != 1) {
          throw new IllegalArgumentException("Expected 1 byte for tinyint, got " + len);
        }
        sink.write((bytes[0] & 0xFF) ^ 0x80);
        return;

      case ProtocolConstants.DataType.SMALLINT:
        if (len != 2) {
          throw new IllegalArgumentException("Expected 2 bytes for smallint, got " + len);
        }
        sink.write((bytes[0] & 0xFF) ^ 0x80);
        sink.write(bytes[1]);
        return;

      case ProtocolConstants.DataType.INT:
        if (len != 4) {
          throw new IllegalArgumentException("Expected 4 bytes for int, got " + len);
        }
        sink.write((bytes[0] & 0xFF) ^ 0x80);
        for (int i = 1; i < len; i++) {
          sink.write(bytes[i]);
        }
        return;

      case ProtocolConstants.DataType.TIMESTAMP:
        if (len != 8) {
          throw new IllegalArgumentException("Expected 8 bytes for timestamp, got " + len);
        }
        sink.write((bytes[0] & 0xFF) ^ 0x80);
        for (int i = 1; i < len; i++) {
          sink.write(bytes[i]);
        }
        return;

      case ProtocolConstants.DataType.BIGINT:
        {
          if (len != 8) {
            throw new IllegalArgumentException("Expected 8 bytes for bigint, got " + len);
          }
          long v = value.getLong(pos);
          writeSignedVarInt(v, sink);
          return;
        }

      case ProtocolConstants.DataType.BOOLEAN:
        if (len != 1) {
          throw new IllegalArgumentException("Expected 1 byte for boolean, got " + len);
        }
        sink.write(bytes[0] == 0 ? 0 : 1);
        return;

      case ProtocolConstants.DataType.DATE:
        if (len != 4) {
          throw new IllegalArgumentException("Expected 4 bytes for date, got " + len);
        }
        for (int i = 0; i < len; i++) {
          sink.write(bytes[i]);
        }
        return;

      case ProtocolConstants.DataType.TIME:
        if (len != 8) {
          throw new IllegalArgumentException("Expected 8 bytes for time, got " + len);
        }
        for (int i = 0; i < len; i++) {
          sink.write(bytes[i]);
        }
        return;

      case ProtocolConstants.DataType.FLOAT:
      case ProtocolConstants.DataType.DOUBLE:
        {
          int expected = type.id == ProtocolConstants.DataType.FLOAT ? 4 : 8;
          if (len != expected) {
            throw new IllegalArgumentException(
                "Expected " + expected + " bytes for float/double, got " + len);
          }
          boolean invert = (bytes[0] & 0xFF) >= 0x80;
          int first = (bytes[0] & 0xFF) | 0x80;
          sink.write(invert ? (first ^ 0xFF) : first);
          for (int i = 1; i < len; i++) {
            int b = bytes[i] & 0xFF;
            sink.write(invert ? (b ^ 0xFF) : b);
          }
          return;
        }

      case ProtocolConstants.DataType.VARCHAR:
      case ProtocolConstants.DataType.ASCII:
      case ProtocolConstants.DataType.BLOB:
      case ProtocolConstants.DataType.INET:
        writeEscapedBytes(bytes, 0, len, sink);
        return;

      case ProtocolConstants.DataType.UUID:
        writeUuidOss50(bytes, sink);
        return;

      case ProtocolConstants.DataType.TIMEUUID:
        writeTimeUuidOss50(bytes, sink);
        return;

      case ProtocolConstants.DataType.VARINT:
        writeVarintOss50(bytes, sink);
        return;

      case ProtocolConstants.DataType.DECIMAL:
        writeDecimalOss50(bytes, sink);
        return;

      case ProtocolConstants.DataType.DURATION:
        writeEscapedBytes(bytes, 0, len, sink);
        return;

      case ProtocolConstants.DataType.TUPLE:
        {
          RawType.RawTuple tt = (RawType.RawTuple) type;
          writeTupleOrUdtOss50(tt.fieldTypes, bytes, sink);
          return;
        }

      case ProtocolConstants.DataType.UDT:
        {
          RawType.RawUdt ut = (RawType.RawUdt) type;
          List<RawType> fieldTypes = new ArrayList<>(ut.fields.values());
          writeTupleOrUdtOss50(fieldTypes, bytes, sink);
          return;
        }

      case ProtocolConstants.DataType.LIST:
        {
          RawType.RawList lt = (RawType.RawList) type;
          writeCollectionOss50(lt.elementType, null, bytes, sink);
          return;
        }

      case ProtocolConstants.DataType.SET:
        {
          RawType.RawSet st = (RawType.RawSet) type;
          writeCollectionOss50(st.elementType, null, bytes, sink);
          return;
        }

      case ProtocolConstants.DataType.MAP:
        {
          RawType.RawMap mt = (RawType.RawMap) type;
          writeCollectionOss50(mt.keyType, mt.valueType, bytes, sink);
          return;
        }

      default:
        throw new UnsupportedOperationException("Unsupported RawType for OSS50 encoding: " + type);
    }
  }

  private static long reorderTimestampBytes(long input) {
    return (input << 48) | ((input << 16) & 0xFFFF00000000L) | (input >>> 32);
  }

  private static long getLongBigEndian(byte[] b, int off) {
    return ((b[off] & 0xFFL) << 56)
        | ((b[off + 1] & 0xFFL) << 48)
        | ((b[off + 2] & 0xFFL) << 40)
        | ((b[off + 3] & 0xFFL) << 32)
        | ((b[off + 4] & 0xFFL) << 24)
        | ((b[off + 5] & 0xFFL) << 16)
        | ((b[off + 6] & 0xFFL) << 8)
        | (b[off + 7] & 0xFFL);
  }

  private static void writeLongBigEndian(long v, Sink sink) {
    for (int shift = 56; shift >= 0; shift -= 8) {
      sink.write((int) (v >>> shift));
    }
  }

  private static void writeUuidOss50(byte[] bytes, Sink sink) {
    if (bytes.length != 16) {
      throw new IllegalArgumentException("Expected 16 bytes for UUID, got " + bytes.length);
    }
    long msb = getLongBigEndian(bytes, 0);
    long lsb = getLongBigEndian(bytes, 8);
    long version = (msb >>> 12) & 0xFL;
    long swizzled =
        version == 1L
            ? reorderTimestampBytes(msb)
            : ((version << 60) | ((msb >>> 4) & 0x0FFFFFFFFFFFF000L) | (msb & 0xFFFL));
    writeLongBigEndian(swizzled, sink);
    writeLongBigEndian(lsb, sink);
  }

  private static void writeTimeUuidOss50(byte[] bytes, Sink sink) {
    if (bytes.length != 16) {
      throw new IllegalArgumentException("Expected 16 bytes for TIMEUUID, got " + bytes.length);
    }
    long msb = getLongBigEndian(bytes, 0);
    long lsb = getLongBigEndian(bytes, 8);
    writeLongBigEndian(reorderTimestampBytes(msb), sink);
    writeLongBigEndian(lsb ^ 0x8080808080808080L, sink);
  }

  private static void writeVarintOss50(byte[] bytes, Sink sink) {
    int limit = bytes.length;
    int start = 0;
    int signbyte = bytes[0] >> 7; // 0x00 or -1 (0xFF)
    while (start < limit && bytes[start] == (byte) signbyte) {
      start++;
    }
    int effLen = limit - start;
    if (effLen < VARINT_FULL_FORM_THRESHOLD) {
      long v = signbyte;
      for (int i = start; i < limit; i++) {
        v = (v << 8) | (bytes[i] & 0xFFL);
      }
      writeSignedVarInt(v, sink);
    } else {
      int sb = signbyte & 0xFF;
      sink.write(sb ^ 0xFF);
      Sink lenSink = new Sink();
      writeUnsignedVarInt(effLen - VARINT_FULL_FORM_THRESHOLD, lenSink);
      for (byte lb : lenSink.toByteArray()) {
        sink.write((lb & 0xFF) ^ sb);
      }
      for (int i = start; i < limit; i++) {
        sink.write(bytes[i]);
      }
    }
  }

  private static void writeDecimalOss50(byte[] bytes, Sink sink) {
    if (bytes.length < 5) {
      throw new IllegalArgumentException("Invalid decimal byte length: " + bytes.length);
    }
    int scale =
        ((bytes[0] & 0xFF) << 24)
            | ((bytes[1] & 0xFF) << 16)
            | ((bytes[2] & 0xFF) << 8)
            | (bytes[3] & 0xFF);
    byte[] unscaled = Arrays.copyOfRange(bytes, 4, bytes.length);
    BigDecimal value = new BigDecimal(new BigInteger(unscaled), scale);
    if (value.compareTo(BigDecimal.ZERO) == 0) {
      sink.write(POSITIVE_DECIMAL_HEADER_MASK);
      return;
    }
    long sc = (((long) value.scale()) - value.precision()) & ~1L;
    boolean negative = value.signum() < 0;
    int exponent = Math.toIntExact(-sc >> 1);
    int modulatedExponent = negative ? -exponent : exponent;
    if (sc < Integer.MIN_VALUE) {
      int mv = Integer.MIN_VALUE;
      value = value.scaleByPowerOfTen(mv);
      sc -= mv;
    }
    BigDecimal mantissa = value.scaleByPowerOfTen(Math.toIntExact(sc)).stripTrailingZeros();
    int exponentBytes = 4 - Integer.numberOfLeadingZeros(Math.abs(modulatedExponent)) / 8;
    int explen =
        DECIMAL_EXPONENT_LENGTH_HEADER_MASK
            + (modulatedExponent < 0 ? -exponentBytes : exponentBytes);
    sink.write(explen + (negative ? NEGATIVE_DECIMAL_HEADER_MASK : POSITIVE_DECIMAL_HEADER_MASK));
    for (int i = exponentBytes - 1; i >= 0; i--) {
      sink.write((modulatedExponent >> (i * 8)) & 0xFF);
    }
    BigDecimal cur = mantissa;
    while (cur.compareTo(BigDecimal.ZERO) != 0) {
      BigDecimal v = cur.scaleByPowerOfTen(2);
      BigDecimal floor = v.setScale(0, RoundingMode.FLOOR);
      cur = v.subtract(floor);
      sink.write(floor.byteValueExact() + 0x80);
    }
    sink.write(DECIMAL_LAST_BYTE);
  }

  private static void writeTupleOrUdtOss50(List<RawType> fieldTypes, byte[] bytes, Sink sink) {
    ByteBuffer bb = ByteBuffer.wrap(bytes);
    List<byte[]> fields = new ArrayList<>(fieldTypes.size());
    for (int i = 0; i < fieldTypes.size() && bb.hasRemaining(); i++) {
      if (bb.remaining() < 4) {
        throw new IllegalArgumentException("Truncated tuple/UDT field length");
      }
      int len = bb.getInt();
      if (len < 0) {
        fields.add(null);
      } else {
        if (len > bb.remaining()) {
          throw new IllegalArgumentException("Truncated tuple/UDT field payload");
        }
        byte[] f = new byte[len];
        bb.get(f);
        fields.add(f);
      }
    }
    // Strip trailing null fields to match Cassandra TupleType.asComparableBytes50.
    int lastNonNull = fields.size() - 1;
    while (lastNonNull >= 0 && fields.get(lastNonNull) == null) {
      lastNonNull--;
    }
    for (int i = 0; i <= lastNonNull; i++) {
      byte[] f = fields.get(i);
      RawType ft = fieldTypes.get(i);
      if (f == null || (f.length == 0 && isFixedLengthNullType(ft))) {
        sink.write(NEXT_CLUSTERING_NULL);
      } else {
        sink.write(NEXT_COMPONENT);
        writeType(ft, ByteBuffer.wrap(f), sink);
      }
    }
    sink.write(TERMINATOR);
  }

  private static void writeCollectionOss50(
      RawType elemOrKeyType, RawType valType, byte[] bytes, Sink sink) {
    ByteBuffer bb = ByteBuffer.wrap(bytes);
    if (bb.remaining() < 4) {
      throw new IllegalArgumentException("Truncated frozen collection count");
    }
    int count = bb.getInt();
    if (count < 0) {
      throw new IllegalArgumentException("Negative frozen collection count: " + count);
    }
    for (int i = 0; i < count; i++) {
      if (bb.remaining() < 4) {
        throw new IllegalArgumentException("Truncated frozen collection element length");
      }
      int kLen = bb.getInt();
      if (kLen < 0) {
        sink.write(NEXT_CLUSTERING_NULL);
      } else {
        if (kLen > bb.remaining()) {
          throw new IllegalArgumentException("Truncated frozen collection element payload");
        }
        byte[] k = new byte[kLen];
        bb.get(k);
        if (kLen == 0 && isFixedLengthNullType(elemOrKeyType)) {
          sink.write(NEXT_CLUSTERING_NULL);
        } else {
          sink.write(NEXT_COMPONENT);
          writeType(elemOrKeyType, ByteBuffer.wrap(k), sink);
        }
      }
      if (valType != null) {
        if (bb.remaining() < 4) {
          throw new IllegalArgumentException("Truncated frozen map value length");
        }
        int vLen = bb.getInt();
        if (vLen < 0) {
          sink.write(NEXT_CLUSTERING_NULL);
        } else {
          if (vLen > bb.remaining()) {
            throw new IllegalArgumentException("Truncated frozen map value payload");
          }
          byte[] v = new byte[vLen];
          bb.get(v);
          if (vLen == 0 && isFixedLengthNullType(valType)) {
            sink.write(NEXT_CLUSTERING_NULL);
          } else {
            sink.write(NEXT_COMPONENT);
            writeType(valType, ByteBuffer.wrap(v), sink);
          }
        }
      }
    }
    sink.write(TERMINATOR);
  }

  public static byte[] encodeMurmur3DecoratedKey(ByteBuffer rawPk) {
    long token = murmur3Token(rawPk);
    Sink sink = new Sink();
    sink.write(NEXT_COMPONENT);
    long biased = token ^ Long.MIN_VALUE;
    for (int shift = 56; shift >= 0; shift -= 8) {
      sink.write((int) (biased >>> shift));
    }
    sink.write(NEXT_COMPONENT);
    byte[] pkBytes = new byte[rawPk.remaining()];
    rawPk.duplicate().get(pkBytes);
    writeEscapedBytes(pkBytes, 0, pkBytes.length, sink);
    sink.write(TERMINATOR);
    return sink.toByteArray();
  }

  public static byte[] encodeClustering(
      List<TrieLayoutDescriptor.ClusteringComponent> ckComponents, List<ByteBuffer> values) {
    if (ckComponents.isEmpty()) {
      // Clustering.EMPTY encodes as a single TERMINATOR (0x38) byte in Cassandra OSS50.
      return new byte[] {(byte) TERMINATOR};
    }
    Sink sink = new Sink();
    for (int i = 0; i < ckComponents.size(); i++) {
      TrieLayoutDescriptor.ClusteringComponent cc = ckComponents.get(i);
      ByteBuffer val = values.get(i);
      if (val == null) {
        sink.write(NEXT_CLUSTERING_NULL);
      } else if (!val.hasRemaining() && isFixedLengthNullType(cc.baseType)) {
        sink.write(cc.reversed ? NEXT_COMPONENT_NULL_REVERSED : NEXT_COMPONENT_NULL);
      } else {
        sink.write(NEXT_COMPONENT);
        sink.reversed = cc.reversed;
        writeType(cc.baseType, val, sink);
        sink.reversed = false;
      }
    }
    sink.write(TERMINATOR);
    return sink.toByteArray();
  }

  public static byte[] encodeCellPath(RawType cellPathType, ByteBuffer cellPathValue) {
    Sink sink = new Sink();
    if (!cellPathValue.hasRemaining() && isFixedLengthNullType(cellPathType)) {
      sink.write(NEXT_CLUSTERING_NULL);
    } else {
      sink.write(NEXT_COMPONENT);
      writeType(cellPathType, cellPathValue, sink);
    }
    sink.write(TERMINATOR);
    return sink.toByteArray();
  }

  private static boolean isFixedLengthNullType(RawType type) {
    switch (type.id) {
      case ProtocolConstants.DataType.VARCHAR:
      case ProtocolConstants.DataType.ASCII:
      case ProtocolConstants.DataType.BLOB:
      case ProtocolConstants.DataType.INET:
      case ProtocolConstants.DataType.DURATION:
        return false;
      default:
        return true;
    }
  }

  private static long murmur3Token(ByteBuffer key) {
    if (!key.hasRemaining()) {
      return Long.MIN_VALUE;
    }
    return ((Murmur3Token) new Murmur3TokenFactory().hash(key.duplicate())).getValue();
  }
}
