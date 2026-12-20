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

import com.datastax.oss.protocol.internal.Message;
import com.datastax.oss.protocol.internal.PrimitiveCodec;
import com.datastax.oss.protocol.internal.PrimitiveSizes;
import io.netty.buffer.ByteBuf;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.UUID;

/** Native-protocol {@code TRIE_MUTATION} request message (opcode {@code 17}). */
public final class TrieMutation extends Message {

  public static final int OPCODE_TRIE_MUTATION = 17;

  public static final int FLAG_HAS_CLIENT_TIMESTAMP = 1 << 0;
  public static final int FLAG_HAS_NOW_IN_SEC = 1 << 1;
  public static final int FLAG_HAS_SERIAL_CONSISTENCY = 1 << 2;
  public static final int FLAG_LOGGED_BATCH = 1 << 3;

  public static final class Entry {
    public final byte[] statementId;
    public final long templateSchemaFingerprint;
    public final UUID tableId;
    public final byte[] triePartitionUpdateBytes;

    public Entry(
        byte[] statementId,
        long templateSchemaFingerprint,
        UUID tableId,
        byte[] triePartitionUpdateBytes) {
      this.statementId = statementId;
      this.templateSchemaFingerprint = templateSchemaFingerprint;
      this.tableId = tableId;
      this.triePartitionUpdateBytes = triePartitionUpdateBytes;
    }
  }

  public final int consistencyLevel;
  public final int flags;
  public final long defaultTimestamp;
  public final long nowInSec;
  public final int serialConsistencyLevel;
  public final List<Entry> entries;

  public TrieMutation(
      int consistencyLevel,
      int flags,
      long defaultTimestamp,
      long nowInSec,
      int serialConsistencyLevel,
      List<Entry> entries) {
    super(false, OPCODE_TRIE_MUTATION);
    this.consistencyLevel = consistencyLevel;
    this.flags = flags;
    this.defaultTimestamp = defaultTimestamp;
    this.nowInSec = nowInSec;
    this.serialConsistencyLevel = serialConsistencyLevel;
    this.entries = Collections.unmodifiableList(new ArrayList<>(entries));
  }

  public boolean hasClientTimestamp() {
    return (flags & FLAG_HAS_CLIENT_TIMESTAMP) != 0;
  }

  public boolean hasClientNowInSec() {
    return (flags & FLAG_HAS_NOW_IN_SEC) != 0;
  }

  public boolean hasSerialConsistency() {
    return (flags & FLAG_HAS_SERIAL_CONSISTENCY) != 0;
  }

  @Override
  public String toString() {
    return "TRIE_MUTATION(cl=" + consistencyLevel + ", entries=" + entries.size() + ")";
  }

  public static final class Codec extends Message.Codec {
    public Codec(int protocolVersion) {
      super(OPCODE_TRIE_MUTATION, protocolVersion);
    }

    @Override
    public <B> void encode(B dest, Message message, PrimitiveCodec<B> encoder) {
      TrieMutation msg = (TrieMutation) message;
      encoder.writeUnsignedShort(msg.consistencyLevel, dest);
      encoder.writeInt(msg.flags, dest);
      if (msg.hasClientTimestamp()) {
        encoder.writeLong(msg.defaultTimestamp, dest);
      }
      if (msg.hasClientNowInSec()) {
        encoder.writeLong(msg.nowInSec, dest);
      }
      if (msg.hasSerialConsistency()) {
        encoder.writeUnsignedShort(msg.serialConsistencyLevel, dest);
      }
      VIntCoding.writeUnsignedVInt32(msg.entries.size(), dest, encoder);
      for (int i = 0; i < msg.entries.size(); i++) {
        Entry e = msg.entries.get(i);
        encoder.writeShortBytes(e.statementId, dest);
        encoder.writeLong(e.templateSchemaFingerprint, dest);
        encoder.writeLong(e.tableId.getMostSignificantBits(), dest);
        encoder.writeLong(e.tableId.getLeastSignificantBits(), dest);
        VIntCoding.writeUnsignedVInt32(e.triePartitionUpdateBytes.length, dest, encoder);
        if (dest instanceof ByteBuf) {
          ((ByteBuf) dest).writeBytes(e.triePartitionUpdateBytes);
        } else {
          for (int b = 0; b < e.triePartitionUpdateBytes.length; b++) {
            encoder.writeByte(e.triePartitionUpdateBytes[b], dest);
          }
        }
      }
    }

    @Override
    public int encodedSize(Message message) {
      TrieMutation msg = (TrieMutation) message;
      int size = PrimitiveSizes.SHORT + PrimitiveSizes.INT;
      if (msg.hasClientTimestamp()) {
        size += PrimitiveSizes.LONG;
      }
      if (msg.hasClientNowInSec()) {
        size += PrimitiveSizes.LONG;
      }
      if (msg.hasSerialConsistency()) {
        size += PrimitiveSizes.SHORT;
      }
      size += VIntCoding.computeUnsignedVIntSize(msg.entries.size());
      for (int i = 0; i < msg.entries.size(); i++) {
        Entry e = msg.entries.get(i);
        size +=
            PrimitiveSizes.sizeOfShortBytes(e.statementId)
                + PrimitiveSizes.LONG
                + 16
                + VIntCoding.computeUnsignedVIntSize(e.triePartitionUpdateBytes.length)
                + e.triePartitionUpdateBytes.length;
      }
      return size;
    }

    @Override
    public <B> Message decode(B source, PrimitiveCodec<B> decoder) {
      int cl = decoder.readUnsignedShort(source);
      int flags = decoder.readInt(source);
      long defaultTs =
          (flags & FLAG_HAS_CLIENT_TIMESTAMP) != 0 ? decoder.readLong(source) : Long.MIN_VALUE;
      long nowInSec = (flags & FLAG_HAS_NOW_IN_SEC) != 0 ? decoder.readLong(source) : -1L;
      int serialCl =
          (flags & FLAG_HAS_SERIAL_CONSISTENCY) != 0 ? decoder.readUnsignedShort(source) : 0;
      int entryCount = VIntCoding.readUnsignedVInt32(source, decoder);
      if (entryCount <= 0 || entryCount > 65535) {
        throw new IllegalArgumentException("Invalid TRIE_MUTATION entryCount: " + entryCount);
      }
      List<Entry> entries = new ArrayList<>(Math.min(entryCount, 64));
      for (int i = 0; i < entryCount; i++) {
        byte[] stmtId = decoder.readShortBytes(source);
        long fp = decoder.readLong(source);
        long msb = decoder.readLong(source);
        long lsb = decoder.readLong(source);
        int len = VIntCoding.readUnsignedVInt32(source, decoder);
        if (len < 0) {
          throw new IllegalArgumentException("Negative TRIE_MUTATION payload length: " + len);
        }
        byte[] payload;
        if (source instanceof ByteBuf) {
          ByteBuf bb = (ByteBuf) source;
          if (len > bb.readableBytes()) {
            throw new IllegalArgumentException("Truncated TRIE_MUTATION payload: " + len);
          }
          payload = new byte[len];
          bb.readBytes(payload);
        } else {
          payload = new byte[len];
          for (int b = 0; b < len; b++) {
            payload[b] = decoder.readByte(source);
          }
        }
        entries.add(new Entry(stmtId, fp, new UUID(msb, lsb), payload));
      }
      return new TrieMutation(cl, flags, defaultTs, nowInSec, serialCl, entries);
    }
  }
}
