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

import com.datastax.oss.protocol.internal.PrimitiveCodec;
import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;

/** Cassandra-compatible unsigned/signed VInt, EncodingStats, and Murmur3 hash utilities. */
public final class VIntCoding {

  public static final long TIMESTAMP_EPOCH = 1442880000000000L; // 2015-09-22T00:00:00Z in micros
  public static final long DELETION_TIME_EPOCH = 1442880000L; // 2015-09-22T00:00:00Z in seconds
  public static final int TTL_EPOCH = 0;

  private VIntCoding() {}

  public static long encodeZigZag64(long n) {
    return (n << 1) ^ (n >> 63);
  }

  public static long decodeZigZag64(long n) {
    return (n >>> 1) ^ -(n & 1L);
  }

  public static int computeUnsignedVIntSize(long value) {
    int magnitude = Long.numberOfLeadingZeros(value | 1L);
    return (639 - magnitude * 9) >> 6;
  }

  public static int computeVIntSize(long value) {
    return computeUnsignedVIntSize(encodeZigZag64(value));
  }

  public static <B> void writeUnsignedVInt(long value, B dest, PrimitiveCodec<B> encoder) {
    int size = computeUnsignedVIntSize(value);
    if (size == 1) {
      encoder.writeByte((byte) value, dest);
      return;
    }
    int extraBytes = size - 1;
    if (size == 9) {
      encoder.writeByte((byte) 0xFF, dest);
      encoder.writeLong(value, dest);
      return;
    }
    int firstByteMask = (~0) << (8 - extraBytes);
    encoder.writeByte((byte) (firstByteMask | (int) (value >>> (extraBytes * 8))), dest);
    for (int shift = (extraBytes - 1) * 8; shift >= 0; shift -= 8) {
      encoder.writeByte((byte) (value >>> shift), dest);
    }
  }

  public static <B> void writeUnsignedVInt32(int value, B dest, PrimitiveCodec<B> encoder) {
    writeUnsignedVInt(Integer.toUnsignedLong(value), dest, encoder);
  }

  public static <B> void writeSignedVInt(long value, B dest, PrimitiveCodec<B> encoder) {
    writeUnsignedVInt(encodeZigZag64(value), dest, encoder);
  }

  public static <B> long readUnsignedVInt(B source, PrimitiveCodec<B> decoder) {
    int firstByte = decoder.readByte(source);
    if (firstByte >= 0) {
      return firstByte;
    }
    int extraBytes = Integer.numberOfLeadingZeros(~(firstByte << 24));
    long retval = firstByte & (0xFF >>> extraBytes);
    for (int i = 0; i < extraBytes; i++) {
      retval = (retval << 8) | (decoder.readByte(source) & 0xFFL);
    }
    return retval;
  }

  public static <B> int readUnsignedVInt32(B source, PrimitiveCodec<B> decoder) {
    long v = readUnsignedVInt(source, decoder);
    if (v < 0 || v > Integer.MAX_VALUE) {
      throw new IllegalArgumentException("Unsigned vint32 out of range: " + v);
    }
    return (int) v;
  }

  public static <B> long readSignedVInt(B source, PrimitiveCodec<B> decoder) {
    return decodeZigZag64(readUnsignedVInt(source, decoder));
  }

  public static void writeUnsignedVInt(long value, ByteArrayOutputStream out) {
    int size = computeUnsignedVIntSize(value);
    if (size == 1) {
      out.write((int) value);
      return;
    }
    int extraBytes = size - 1;
    if (size == 9) {
      out.write(0xFF);
      for (int shift = 56; shift >= 0; shift -= 8) {
        out.write((int) (value >>> shift));
      }
      return;
    }
    int firstByteMask = (~0) << (8 - extraBytes);
    out.write(firstByteMask | (int) (value >>> (extraBytes * 8)));
    for (int shift = (extraBytes - 1) * 8; shift >= 0; shift -= 8) {
      out.write((int) (value >>> shift));
    }
  }

  public static void writeUnsignedVInt32(int value, ByteArrayOutputStream out) {
    writeUnsignedVInt(Integer.toUnsignedLong(value), out);
  }

  public static void writeSignedVInt(long value, ByteArrayOutputStream out) {
    writeUnsignedVInt(encodeZigZag64(value), out);
  }

  public static void writeReversedUnsignedVInt(long value, ByteArrayOutputStream out) {
    int size = computeUnsignedVIntSize(value);
    if (size == 1) {
      out.write((int) value);
      return;
    }
    int extraBytes = size - 1;
    if (size == 9) {
      for (int shift = 0; shift <= 56; shift += 8) {
        out.write((int) (value >>> shift));
      }
      out.write(0xFF);
      return;
    }
    for (int shift = 0; shift <= (extraBytes - 1) * 8; shift += 8) {
      out.write((int) (value >>> shift));
    }
    int firstByteMask = (~0) << (8 - extraBytes);
    out.write(firstByteMask | (int) (value >>> (extraBytes * 8)));
  }

  public static final class ByteCursor {
    public final byte[] data;
    public int pos;
    public final int end;

    public ByteCursor(byte[] data, int pos, int end) {
      this.data = data;
      this.pos = pos;
      this.end = end;
    }

    public int readByte() {
      if (pos >= end) {
        throw new IllegalArgumentException("Unexpected end of buffer at " + pos);
      }
      return data[pos++];
    }

    public int readUnsignedByte() {
      return readByte() & 0xFF;
    }

    public long readUnsignedVInt() {
      int firstByte = readByte();
      if (firstByte >= 0) {
        return firstByte;
      }
      int extraBytes = Integer.numberOfLeadingZeros(~(firstByte << 24));
      long retval = firstByte & (0xFF >>> extraBytes);
      for (int i = 0; i < extraBytes; i++) {
        retval = (retval << 8) | readUnsignedByte();
      }
      return retval;
    }

    public long readSignedVInt() {
      return decodeZigZag64(readUnsignedVInt());
    }

    public int remaining() {
      return end - pos;
    }
  }

  /** Immutable copy of Cassandra EncodingStats for timestamp/localDeletionTime/TTL deltas. */
  public static final class EncodingStats {
    public static final EncodingStats NO_STATS =
        new EncodingStats(TIMESTAMP_EPOCH, DELETION_TIME_EPOCH, TTL_EPOCH);

    public final long minTimestamp;
    public final long minLocalDeletionTime;
    public final int minTtl;

    public EncodingStats(long minTimestamp, long minLocalDeletionTime, int minTtl) {
      this.minTimestamp = minTimestamp;
      this.minLocalDeletionTime = minLocalDeletionTime;
      this.minTtl = minTtl;
    }

    @Override
    public boolean equals(Object o) {
      if (this == o) return true;
      if (!(o instanceof EncodingStats)) return false;
      EncodingStats that = (EncodingStats) o;
      return minTimestamp == that.minTimestamp
          && minLocalDeletionTime == that.minLocalDeletionTime
          && minTtl == that.minTtl;
    }

    @Override
    public int hashCode() {
      int h = Long.hashCode(minTimestamp);
      h = 31 * h + Long.hashCode(minLocalDeletionTime);
      h = 31 * h + minTtl;
      return h;
    }
  }

  /**
   * Cassandra-exact Murmur3 x64 128-bit hash (returns primary 64-bit token matching
   * Murmur3Partitioner).
   */
  public static long murmur3Token(ByteBuffer key) {
    int offset = key.position();
    int length = key.remaining();
    if (length == 0) {
      return Long.MIN_VALUE;
    }
    long h1 = 0L;
    long h2 = 0L;
    long c1 = 0x87c37b91114253d5L;
    long c2 = 0x4cf5ad432745937fL;

    int nblocks = length >> 4;
    for (int i = 0; i < nblocks; i++) {
      long k1 = getLittleEndianLong(key, offset + (i << 4));
      long k2 = getLittleEndianLong(key, offset + (i << 4) + 8);

      k1 *= c1;
      k1 = Long.rotateLeft(k1, 31);
      k1 *= c2;
      h1 ^= k1;

      h1 = Long.rotateLeft(h1, 27);
      h1 += h2;
      h1 = h1 * 5 + 0x52dce729L;

      k2 *= c2;
      k2 = Long.rotateLeft(k2, 33);
      k2 *= c1;
      h2 ^= k2;

      h2 = Long.rotateLeft(h2, 31);
      h2 += h1;
      h2 = h2 * 5 + 0x38495ab5L;
    }

    int tail = offset + (nblocks << 4);
    long k1 = 0L;
    long k2 = 0L;
    switch (length & 15) {
      case 15:
        k2 ^= ((long) key.get(tail + 14)) << 48;
      case 14:
        k2 ^= ((long) key.get(tail + 13)) << 40;
      case 13:
        k2 ^= ((long) key.get(tail + 12)) << 32;
      case 12:
        k2 ^= ((long) key.get(tail + 11)) << 24;
      case 11:
        k2 ^= ((long) key.get(tail + 10)) << 16;
      case 10:
        k2 ^= ((long) key.get(tail + 9)) << 8;
      case 9:
        k2 ^= ((long) key.get(tail + 8));
        k2 *= c2;
        k2 = Long.rotateLeft(k2, 33);
        k2 *= c1;
        h2 ^= k2;
      case 8:
        k1 ^= ((long) key.get(tail + 7)) << 56;
      case 7:
        k1 ^= ((long) key.get(tail + 6)) << 48;
      case 6:
        k1 ^= ((long) key.get(tail + 5)) << 40;
      case 5:
        k1 ^= ((long) key.get(tail + 4)) << 32;
      case 4:
        k1 ^= ((long) key.get(tail + 3)) << 24;
      case 3:
        k1 ^= ((long) key.get(tail + 2)) << 16;
      case 2:
        k1 ^= ((long) key.get(tail + 1)) << 8;
      case 1:
        k1 ^= ((long) key.get(tail));
        k1 *= c1;
        k1 = Long.rotateLeft(k1, 31);
        k1 *= c2;
        h1 ^= k1;
        break;
      default:
        break;
    }

    h1 ^= length;
    h2 ^= length;
    h1 += h2;
    h2 += h1;
    h1 = fmix(h1);
    h2 = fmix(h2);
    h1 += h2;
    return h1 == Long.MIN_VALUE ? Long.MAX_VALUE : h1;
  }

  private static long getLittleEndianLong(ByteBuffer buf, int pos) {
    return (buf.get(pos) & 0xFFL)
        | ((buf.get(pos + 1) & 0xFFL) << 8)
        | ((buf.get(pos + 2) & 0xFFL) << 16)
        | ((buf.get(pos + 3) & 0xFFL) << 24)
        | ((buf.get(pos + 4) & 0xFFL) << 32)
        | ((buf.get(pos + 5) & 0xFFL) << 40)
        | ((buf.get(pos + 6) & 0xFFL) << 48)
        | ((buf.get(pos + 7) & 0xFFL) << 56);
  }

  private static long fmix(long k) {
    k ^= k >>> 33;
    k *= 0xff51afd7ed558ccdL;
    k ^= k >>> 33;
    k *= 0xc4ceb9fe1a85ec53L;
    k ^= k >>> 33;
    return k;
  }
}
