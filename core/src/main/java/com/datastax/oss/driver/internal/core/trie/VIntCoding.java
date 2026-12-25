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

/** Cassandra-compatible unsigned variable-length integers. */
public final class VIntCoding {

  private VIntCoding() {}

  public static int computeUnsignedVIntSize(long value) {
    int magnitude = Long.numberOfLeadingZeros(value | 1L);
    return (639 - magnitude * 9) >> 6;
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

  /** Returns the position after the unsigned vint at {@code pos}, which must end by {@code end}. */
  static int skipUnsignedVInt(byte[] data, int pos, int end) {
    int next = pos + 1;
    if (pos < end && data[pos] < 0) {
      next += Integer.numberOfLeadingZeros(~(data[pos] << 24));
    }
    if (next > end) {
      throw new IllegalArgumentException("Unexpected end of buffer at " + end);
    }
    return next;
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

    public int remaining() {
      return end - pos;
    }
  }
}
