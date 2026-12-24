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

import com.datastax.oss.protocol.internal.ProtocolConstants;
import com.datastax.oss.protocol.internal.response.result.RawType;
import java.io.ByteArrayOutputStream;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/**
 * Decoder of Cassandra's {@code OSS50} byte-comparable form of native-protocol {@link RawType}
 * values, composite partition/clustering keys, decorated keys, and column index keys.
 */
public final class ByteComparableCodec {

  public static final int ESCAPE = 0x00;
  public static final int ESCAPED_0_CONT = 0xFE;
  public static final int ESCAPED_0_DONE = 0xFF;

  public static final int EXCLUDED = 0x18;
  public static final int TERMINATOR = 0x38;
  public static final int NEXT_CLUSTERING_NULL = 0x3E;
  public static final int NEXT_COMPONENT_NULL = 0x3F;
  public static final int NEXT_COMPONENT = 0x40;
  public static final int NEXT_COMPONENT_NULL_REVERSED = 0x41;

  private static final int NEGATIVE_DECIMAL_HEADER_MASK = 0x00;
  private static final int POSITIVE_DECIMAL_HEADER_MASK = 0x80;
  private static final int DECIMAL_EXPONENT_LENGTH_HEADER_MASK = 0x40;
  private static final int DECIMAL_LAST_BYTE = 0x00;
  private static final BigInteger HUNDRED = BigInteger.valueOf(100);
  private static final int VARINT_FULL_FORM_THRESHOLD = 7;

  private ByteComparableCodec() {}

  /**
   * Peekable reader over an OSS50 byte slice, supporting bitwise inversion for reversed components.
   */
  public static final class Peekable {
    private byte[] buf;
    private int pos;
    private int end;
    private boolean reversed;

    public Peekable(byte[] buf, int pos, int end) {
      reset(buf, pos, end);
    }

    void reset(byte[] buf, int pos, int end) {
      this.buf = buf;
      this.pos = pos;
      this.end = end;
      this.reversed = false;
    }

    public int pos() {
      return pos;
    }

    public int remaining() {
      return end - pos;
    }

    public int peek() {
      if (pos >= end) {
        return -1;
      }
      int b = buf[pos] & 0xFF;
      return reversed ? (b ^ 0xFF) : b;
    }

    public int next() {
      if (pos >= end) {
        return -1;
      }
      int b = buf[pos++] & 0xFF;
      return reversed ? (b ^ 0xFF) : b;
    }

    /**
     * Reads escaped bytes that contain no zero, or returns null without moving if they have one or
     * are truncated.
     */
    private byte[] nextWithoutZeros() {
      byte escape = (byte) (reversed ? ESCAPE ^ 0xFF : ESCAPE);
      int i = pos;
      while (i < end && buf[i] != escape) {
        i++;
      }
      if (i == end) {
        return null;
      }
      if (i + 1 < end) {
        int next = (buf[i + 1] & 0xFF) ^ (reversed ? 0xFF : 0);
        if (next == ESCAPED_0_CONT || next == ESCAPED_0_DONE) {
          return null;
        }
      }
      byte[] out = Arrays.copyOfRange(buf, pos, i);
      if (reversed) {
        for (int k = 0; k < out.length; k++) {
          out[k] ^= (byte) 0xFF;
        }
      }
      pos = i + 1;
      return out;
    }

    public void setReversed(boolean reversed) {
      this.reversed = reversed;
    }
  }

  // ---- Variable-length integers (column ids, bigint, varint) ----

  public static long decodeUnsignedVarInt(Peekable in) {
    int b = in.next();
    if (b < 0) {
      throw new IllegalArgumentException("Unexpected EOF decoding OSS50 unsigned varint");
    }
    int extraBytes = Integer.numberOfLeadingZeros(~(b << 24));
    long value = b & (0xFF >>> extraBytes);
    for (int i = 0; i < extraBytes; i++) {
      int nb = in.next();
      if (nb < 0) {
        throw new IllegalArgumentException("Truncated OSS50 unsigned varint");
      }
      value = (value << 8) | nb;
    }
    return value;
  }

  public static long decodeSignedVarInt(Peekable in) {
    int b = nextOrThrow(in);
    boolean negative = b < 0x80;
    int normalized = negative ? (b ^ 0xFF) : b;
    int extraBytes =
        Integer.numberOfLeadingZeros(~(normalized << 25)); // count leading 1s after sign bit
    if (extraBytes == 7) {
      // 8-byte (49..55-bit) or 9-byte (56..63-bit) form: mirror Cassandra's
      // ByteSourceInverse.getVariableLengthInteger sign-bit check on byte 2.
      long sum = 0L;
      for (int i = 0; i < 7; i++) {
        sum = (sum << 8) | nextOrThrow(in);
      }
      if ((((int) (sum >>> 48) ^ b) & 0x80) == 0) {
        sum = ((sum << 8) | nextOrThrow(in)) ^ Long.MIN_VALUE;
      } else {
        long signExt = negative ? -1L : 0L;
        sum |= (signExt << 56);
      }
      return sum;
    }
    long negMask = negative ? -1L : 0L;
    long v = normalized & (0x7F >>> extraBytes);
    for (int i = 0; i < extraBytes; i++) {
      int nb = nextOrThrow(in);
      v = (v << 8) | (negative ? (nb ^ 0xFF) : nb);
    }
    return v ^ negMask;
  }

  /** Whether a separator stands for a null, or for an empty value of a type of fixed length. */
  private static boolean isNullComponent(int separator) {
    return separator == NEXT_CLUSTERING_NULL || separator == NEXT_COMPONENT_NULL;
  }

  private static int nextOrThrow(Peekable in) {
    int b = in.next();
    if (b < 0) {
      throw new IllegalArgumentException("Unexpected EOF decoding OSS50 byte-comparable stream");
    }
    return b;
  }

  // ---- Escaped bytes (text, ascii, blob, inet, duration, partition keys) ----

  public static byte[] decodeEscapedBytes(Peekable in) {
    byte[] plain = in.nextWithoutZeros();
    if (plain != null) {
      return plain;
    }
    ByteArrayOutputStream out = new ByteArrayOutputStream(16);
    while (true) {
      int b = in.next();
      if (b < 0) {
        throw new IllegalArgumentException("Unexpected EOF in OSS50 escaped bytes");
      }
      if (b == ESCAPE) {
        int next = in.peek();
        if (next == ESCAPED_0_CONT || next == ESCAPED_0_DONE) {
          out.write(0);
          while (true) {
            int esc = in.next();
            if (esc == ESCAPED_0_DONE) {
              break;
            }
            if (esc == ESCAPED_0_CONT) {
              int after = in.peek();
              if (after == ESCAPED_0_CONT || after == ESCAPED_0_DONE) {
                out.write(0);
              } else {
                // Sequence ended in 0x00 (finished with ESCAPED_0_CONT).
                return out.toByteArray();
              }
            } else {
              throw new IllegalArgumentException(
                  "Invalid escape byte in OSS50 escaped bytes: 0x" + Integer.toHexString(esc));
            }
          }
        } else {
          return out.toByteArray();
        }
      } else {
        out.write(b);
      }
    }
  }

  // ---- Values of a RawType ----

  public static ByteBuffer readType(RawType type, Peekable in) {
    switch (type.id) {
      case ProtocolConstants.DataType.TINYINT:
        return readSignedFixed(in, 1);
      case ProtocolConstants.DataType.SMALLINT:
        return readSignedFixed(in, 2);
      case ProtocolConstants.DataType.INT:
        return readSignedFixed(in, 4);
      case ProtocolConstants.DataType.TIMESTAMP:
        return readSignedFixed(in, 8);

      case ProtocolConstants.DataType.BIGINT:
        {
          long v = decodeSignedVarInt(in);
          ByteBuffer bb = ByteBuffer.allocate(8);
          bb.putLong(0, v);
          return bb;
        }

      case ProtocolConstants.DataType.BOOLEAN:
        return readUnsignedFixed(in, 1);
      case ProtocolConstants.DataType.DATE:
        return readUnsignedFixed(in, 4);
      case ProtocolConstants.DataType.TIME:
        return readUnsignedFixed(in, 8);

      case ProtocolConstants.DataType.FLOAT:
        return readFloatFixed(in, 4);
      case ProtocolConstants.DataType.DOUBLE:
        return readFloatFixed(in, 8);

      case ProtocolConstants.DataType.VARCHAR:
      case ProtocolConstants.DataType.ASCII:
      case ProtocolConstants.DataType.BLOB:
      case ProtocolConstants.DataType.INET:
        return ByteBuffer.wrap(decodeEscapedBytes(in));

      case ProtocolConstants.DataType.UUID:
        return ByteBuffer.wrap(readUuidOss50(in));

      case ProtocolConstants.DataType.TIMEUUID:
        return ByteBuffer.wrap(readTimeUuidOss50(in));

      case ProtocolConstants.DataType.VARINT:
        return ByteBuffer.wrap(readVarintOss50(in));

      case ProtocolConstants.DataType.DECIMAL:
        return ByteBuffer.wrap(readDecimalOss50(in));

      case ProtocolConstants.DataType.DURATION:
        return ByteBuffer.wrap(readDurationOss50(in));

      case ProtocolConstants.DataType.TUPLE:
        {
          RawType.RawTuple tt = (RawType.RawTuple) type;
          return ByteBuffer.wrap(readTupleOrUdtOss50(tt.fieldTypes, in));
        }

      case ProtocolConstants.DataType.UDT:
        {
          RawType.RawUdt ut = (RawType.RawUdt) type;
          List<RawType> fieldTypes = new ArrayList<>(ut.fields.values());
          return ByteBuffer.wrap(readTupleOrUdtOss50(fieldTypes, in));
        }

      case ProtocolConstants.DataType.LIST:
        {
          RawType.RawList lt = (RawType.RawList) type;
          return ByteBuffer.wrap(readCollectionOss50(lt.elementType, null, in));
        }

      case ProtocolConstants.DataType.SET:
        {
          RawType.RawSet st = (RawType.RawSet) type;
          return ByteBuffer.wrap(readCollectionOss50(st.elementType, null, in));
        }

      case ProtocolConstants.DataType.MAP:
        {
          RawType.RawMap mt = (RawType.RawMap) type;
          return ByteBuffer.wrap(readCollectionOss50(mt.keyType, mt.valueType, in));
        }

      default:
        throw new UnsupportedOperationException("Unsupported RawType for OSS50 decoding: " + type);
    }
  }

  private static ByteBuffer readSignedFixed(Peekable in, int len) {
    byte[] out = new byte[len];
    out[0] = (byte) (nextOrThrow(in) ^ 0x80);
    for (int i = 1; i < len; i++) {
      out[i] = (byte) nextOrThrow(in);
    }
    return ByteBuffer.wrap(out);
  }

  private static ByteBuffer readUnsignedFixed(Peekable in, int len) {
    byte[] out = new byte[len];
    for (int i = 0; i < len; i++) {
      out[i] = (byte) nextOrThrow(in);
    }
    return ByteBuffer.wrap(out);
  }

  private static ByteBuffer readFloatFixed(Peekable in, int len) {
    byte[] out = new byte[len];
    int first = nextOrThrow(in);
    boolean negative = first < 0x80;
    out[0] = (byte) (negative ? (first ^ 0xFF) : (first & 0x7F));
    for (int i = 1; i < len; i++) {
      int b = nextOrThrow(in);
      out[i] = (byte) (negative ? (b ^ 0xFF) : b);
    }
    return ByteBuffer.wrap(out);
  }

  // ---- UUID / TimeUUID ----
  private static long reorderBackTimestampBytes(long input) {
    return (input << 32) | ((input >>> 16) & 0xFFFF0000L) | (input >>> 48);
  }

  private static long readLongBigEndian(Peekable in) {
    long v = 0L;
    for (int i = 0; i < 8; i++) {
      v = (v << 8) | (nextOrThrow(in) & 0xFFL);
    }
    return v;
  }

  private static byte[] makeUuidBytes(long hi, long lo) {
    byte[] out = new byte[16];
    for (int i = 0; i < 8; i++) {
      out[i] = (byte) (hi >>> (56 - i * 8));
      out[8 + i] = (byte) (lo >>> (56 - i * 8));
    }
    return out;
  }

  private static byte[] readUuidOss50(Peekable in) {
    long hiBits = readLongBigEndian(in);
    long loBits = readLongBigEndian(in);
    long uuidVersion = (hiBits >>> 60) & 0xFL;
    if (uuidVersion == 1L) {
      hiBits = reorderBackTimestampBytes(hiBits);
    } else {
      hiBits =
          ((hiBits << 4) & 0xFFFFFFFFFFFF0000L)
              | (uuidVersion << 12)
              | (hiBits & 0x0000000000000FFFL);
    }
    return makeUuidBytes(hiBits, loBits);
  }

  private static byte[] readTimeUuidOss50(Peekable in) {
    long hiBits = reorderBackTimestampBytes(readLongBigEndian(in));
    long loBits = readLongBigEndian(in) ^ 0x8080808080808080L;
    return makeUuidBytes(hiBits, loBits);
  }

  // ---- Varint (IntegerType) ----
  private static byte[] readVarintOss50(Peekable in) {
    int first = in.peek();
    if (first < 0) {
      throw new IllegalArgumentException("Unexpected EOF decoding OSS50 varint");
    }
    if (first == 0x00 || first == 0xFF) {
      in.next();
      boolean negative = first == 0x00;
      int sb = negative ? 0xFF : 0x00;
      int lb = nextOrThrow(in) ^ sb;
      int extraBytes = Integer.numberOfLeadingZeros(~(lb << 24));
      if (extraBytes > 8) {
        throw new IllegalArgumentException("Invalid OSS50 varint length prefix");
      }
      long extraLen = lb & (0xFF >>> extraBytes);
      for (int i = 0; i < extraBytes; i++) {
        extraLen = (extraLen << 8) | (nextOrThrow(in) ^ sb);
      }
      if (extraLen < 0) {
        throw new IllegalArgumentException("OSS50 varint length overflow");
      }
      int totalLen = Math.toIntExact(Math.addExact(extraLen, VARINT_FULL_FORM_THRESHOLD));
      if (totalLen < VARINT_FULL_FORM_THRESHOLD || totalLen > in.remaining()) {
        throw new IllegalArgumentException("Truncated OSS50 varint payload: " + totalLen);
      }
      int firstPayloadByte = nextOrThrow(in);
      boolean needSignByte = (firstPayloadByte & 0x80) != (sb & 0x80);
      byte[] out = new byte[needSignByte ? totalLen + 1 : totalLen];
      int off = 0;
      if (needSignByte) {
        out[off++] = (byte) sb;
      }
      out[off++] = (byte) firstPayloadByte;
      for (int i = 1; i < totalLen; i++) {
        out[off++] = (byte) nextOrThrow(in);
      }
      return out;
    }
    long v = decodeSignedVarInt(in);
    return BigInteger.valueOf(v).toByteArray();
  }

  // ---- Decimal (DecimalType) ----
  private static byte[] readDecimalOss50(Peekable in) {
    int headerBits = nextOrThrow(in);
    if (headerBits == POSITIVE_DECIMAL_HEADER_MASK) {
      return new byte[] {0, 0, 0, 0, 0};
    }
    boolean isNegative = headerBits < POSITIVE_DECIMAL_HEADER_MASK;
    headerBits -= isNegative ? NEGATIVE_DECIMAL_HEADER_MASK : POSITIVE_DECIMAL_HEADER_MASK;
    headerBits -= DECIMAL_EXPONENT_LENGTH_HEADER_MASK;
    boolean isExpNegative = headerBits < 0;
    int expBytes = isExpNegative ? -headerBits : headerBits;
    if (expBytes > 4) {
      throw new IllegalArgumentException("Invalid OSS50 decimal exponent byte count: " + expBytes);
    }
    int exponent = isExpNegative ? -1 : 0;
    for (int i = 0; i < expBytes; i++) {
      exponent = (exponent << 8) | nextOrThrow(in);
    }
    long longExp = isNegative ? -(long) exponent : (long) exponent;

    BigInteger mantissa = BigInteger.ZERO;
    int curr = nextOrThrow(in);
    while (curr > DECIMAL_LAST_BYTE) {
      int digit = curr - 0x80;
      mantissa = mantissa.multiply(HUNDRED).add(BigInteger.valueOf(digit));
      longExp--;
      curr = nextOrThrow(in);
    }
    long finalScaleLong = -longExp * 2L;
    if (finalScaleLong < Integer.MIN_VALUE - 2L || finalScaleLong > Integer.MAX_VALUE + 2L) {
      throw new IllegalArgumentException("OSS50 decimal scale out of 32-bit int range");
    }
    while (finalScaleLong < Integer.MIN_VALUE) {
      mantissa = mantissa.multiply(BigInteger.TEN);
      finalScaleLong++;
    }
    while (finalScaleLong > Integer.MAX_VALUE) {
      BigInteger[] divRem = mantissa.divideAndRemainder(BigInteger.TEN);
      if (divRem[1].signum() != 0) {
        throw new IllegalArgumentException("OSS50 decimal scale overflows 32-bit int");
      }
      mantissa = divRem[0];
      finalScaleLong--;
    }
    int finalScale = (int) finalScaleLong;
    byte[] unscaled = mantissa.toByteArray();
    byte[] out = new byte[4 + unscaled.length];
    out[0] = (byte) (finalScale >>> 24);
    out[1] = (byte) (finalScale >>> 16);
    out[2] = (byte) (finalScale >>> 8);
    out[3] = (byte) finalScale;
    System.arraycopy(unscaled, 0, out, 4, unscaled.length);
    return out;
  }

  // ---- Duration (DurationType): Cassandra escapes the raw duration bytes ----
  private static byte[] readDurationOss50(Peekable in) {
    return decodeEscapedBytes(in);
  }

  // ---- Frozen Tuple / UDT ----
  private static byte[] readTupleOrUdtOss50(List<RawType> fieldTypes, Peekable in) {
    ByteArrayOutputStream out = new ByteArrayOutputStream(32);
    for (int i = 0; i < fieldTypes.size(); i++) {
      int sep = nextOrThrow(in);
      if (sep == TERMINATOR) {
        return out.toByteArray();
      }
      if (isNullComponent(sep)) {
        writeInt32(out, -1);
      } else if (sep == NEXT_COMPONENT) {
        ByteBuffer val = readType(fieldTypes.get(i), in);
        int len = val.remaining();
        writeInt32(out, len);
        byte[] arr = new byte[len];
        val.duplicate().get(arr);
        out.write(arr, 0, len);
      } else {
        throw new IllegalArgumentException(
            "Unexpected separator in OSS50 tuple/UDT: 0x" + Integer.toHexString(sep));
      }
    }
    int term = nextOrThrow(in);
    if (term != TERMINATOR) {
      throw new IllegalArgumentException(
          "Expected TERMINATOR after OSS50 tuple/UDT, got 0x" + Integer.toHexString(term));
    }
    return out.toByteArray();
  }

  // ---- Frozen List / Set / Map ----
  private static byte[] readCollectionOss50(RawType elemOrKeyType, RawType valType, Peekable in) {
    List<byte[]> items = new ArrayList<>();
    while (true) {
      int sep = in.next();
      if (sep == TERMINATOR) {
        break;
      }
      if (isNullComponent(sep)) {
        // Collections have no nulls, so this is an empty element.
        items.add(new byte[0]);
      } else if (sep == NEXT_COMPONENT) {
        ByteBuffer bb = readType(elemOrKeyType, in);
        byte[] arr = new byte[bb.remaining()];
        bb.duplicate().get(arr);
        items.add(arr);
      } else {
        throw new IllegalArgumentException(
            "Unexpected separator in OSS50 collection: 0x" + Integer.toHexString(sep));
      }
      if (valType != null) {
        int vSep = in.next();
        if (isNullComponent(vSep)) {
          items.add(new byte[0]);
        } else if (vSep == NEXT_COMPONENT) {
          ByteBuffer bb = readType(valType, in);
          byte[] arr = new byte[bb.remaining()];
          bb.duplicate().get(arr);
          items.add(arr);
        } else {
          throw new IllegalArgumentException(
              "Unexpected value separator in OSS50 map: 0x" + Integer.toHexString(vSep));
        }
      }
    }
    int count = valType == null ? items.size() : items.size() / 2;
    ByteArrayOutputStream out = new ByteArrayOutputStream(4 + items.size() * 8);
    writeInt32(out, count);
    for (byte[] item : items) {
      writeInt32(out, item.length);
      out.write(item, 0, item.length);
    }
    return out.toByteArray();
  }

  // ---- Composite Partition Key (CQL wire format <-> components) ----

  public static ByteBuffer[] unpackPartitionKey(ByteBuffer rawPk, int componentCount) {
    if (componentCount == 1) {
      return new ByteBuffer[] {rawPk.duplicate()};
    }
    ByteBuffer[] out = new ByteBuffer[componentCount];
    ByteBuffer dup = rawPk.duplicate();
    for (int i = 0; i < componentCount; i++) {
      int len = ((dup.get() & 0xFF) << 8) | (dup.get() & 0xFF);
      ByteBuffer slice = dup.slice();
      slice.limit(len);
      out[i] = slice;
      dup.position(dup.position() + len + 1); // skip component + EOC byte
    }
    return out;
  }

  // ---- Decorated keys ----

  public static ByteBuffer decodeDecoratedKeyRawPk(byte partitionerId, Peekable in) {
    int sep1 = in.next();
    if (sep1 != NEXT_COMPONENT) {
      throw new IllegalArgumentException(
          "Expected NEXT_COMPONENT at start of DecoratedKey, got 0x" + Integer.toHexString(sep1));
    }
    if (partitionerId == TrieLayoutDescriptor.PARTITIONER_MURMUR3) {
      // Skip 8-byte token
      for (int i = 0; i < 8; i++) {
        if (in.next() < 0) {
          throw new IllegalArgumentException("Truncated Murmur3 token in DecoratedKey");
        }
      }
      int sep2 = in.next();
      if (sep2 != NEXT_COMPONENT) {
        throw new IllegalArgumentException("Expected NEXT_COMPONENT before DecoratedKey raw bytes");
      }
      byte[] rawPk = decodeEscapedBytes(in);
      int term = in.next();
      if (term != TERMINATOR) {
        throw new IllegalArgumentException("Expected TERMINATOR after DecoratedKey");
      }
      return ByteBuffer.wrap(rawPk);
    } else if (partitionerId == TrieLayoutDescriptor.PARTITIONER_BYTE_ORDERED) {
      // ByteOrderedPartitioner emits both token (escaped bytes) and raw key (escaped bytes).
      decodeEscapedBytes(in);
      int sep2 = nextOrThrow(in);
      if (sep2 != NEXT_COMPONENT) {
        throw new IllegalArgumentException(
            "Expected NEXT_COMPONENT before ByteOrdered DecoratedKey raw bytes");
      }
      byte[] rawPk = decodeEscapedBytes(in);
      int term = nextOrThrow(in);
      if (term != TERMINATOR) {
        throw new IllegalArgumentException("Expected TERMINATOR after ByteOrdered DecoratedKey");
      }
      return ByteBuffer.wrap(rawPk);
    } else {
      // RandomPartitioner: varint token + NEXT_COMPONENT + rawPk + TERMINATOR
      readVarintOss50(in);
      int sep2 = in.next();
      if (sep2 != NEXT_COMPONENT) {
        throw new IllegalArgumentException(
            "Expected NEXT_COMPONENT before RandomPartitioner raw bytes");
      }
      byte[] rawPk = decodeEscapedBytes(in);
      int term = in.next();
      if (term != TERMINATOR) {
        throw new IllegalArgumentException(
            "Expected TERMINATOR after RandomPartitioner DecoratedKey");
      }
      return ByteBuffer.wrap(rawPk);
    }
  }

  // ---- Clustering keys and cell paths ----

  /**
   * Decodes the components from {@code first} on into {@code values}, and the position in {@code
   * in} where each one ends into {@code ends}.
   */
  static void decodeClustering(
      List<TrieLayoutDescriptor.ClusteringComponent> ckComponents,
      Peekable in,
      int first,
      ByteBuffer[] values,
      int[] ends) {
    for (int i = first; i < values.length; i++) {
      TrieLayoutDescriptor.ClusteringComponent cc = ckComponents.get(i);
      int sep = nextOrThrow(in);
      if (sep == NEXT_CLUSTERING_NULL) {
        values[i] = null;
      } else if (sep == NEXT_COMPONENT_NULL || sep == NEXT_COMPONENT_NULL_REVERSED) {
        values[i] = ByteBuffer.allocate(0);
      } else if (sep == NEXT_COMPONENT) {
        in.setReversed(cc.reversed);
        values[i] = readType(cc.baseType, in);
        in.setReversed(false);
      } else {
        throw new IllegalArgumentException(
            "Unexpected separator in OSS50 clustering: 0x" + Integer.toHexString(sep));
      }
      ends[i] = in.pos();
    }
    int term = in.next();
    if (term != TERMINATOR) {
      throw new IllegalArgumentException(
          "Expected TERMINATOR after OSS50 clustering, got 0x" + Integer.toHexString(term));
    }
  }

  public static ByteBuffer decodeCellPath(RawType cellPathType, Peekable in) {
    int sep = in.next();
    ByteBuffer val;
    if (sep == NEXT_COMPONENT) {
      val = readType(cellPathType, in);
    } else if (isNullComponent(sep)) {
      val = ByteBuffer.allocate(0);
    } else {
      throw new IllegalArgumentException(
          "Unexpected separator in OSS50 cellPath: 0x" + Integer.toHexString(sep));
    }
    int term = in.next();
    if (term != TERMINATOR) {
      throw new IllegalArgumentException(
          "Expected TERMINATOR after OSS50 cellPath, got 0x" + Integer.toHexString(term));
    }
    return val;
  }

  private static void writeInt32(ByteArrayOutputStream out, int v) {
    out.write((v >>> 24) & 0xFF);
    out.write((v >>> 16) & 0xFF);
    out.write((v >>> 8) & 0xFF);
    out.write(v & 0xFF);
  }
}
