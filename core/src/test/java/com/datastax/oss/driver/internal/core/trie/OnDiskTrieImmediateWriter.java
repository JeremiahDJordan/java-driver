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

import java.io.ByteArrayOutputStream;
import java.util.ArrayList;
import java.util.List;

/** Writes tries with the nodes of {@code TRIE_ROWS} segments. */
public final class OnDiskTrieImmediateWriter {

  private static final int MAX_LEAF_PATH_LENGTH = 255;
  private static final int MAX_CHAIN_LENGTH = 256;
  private static final int MAX_SPARSE_CHILDREN = 32;

  /** The first code of the leaves with a path, by the number of bytes left out at its end. */
  private static final int[] WHOLE_LEAVES = {0x20, 0x24, 0x2A};

  private static final int[] LEAVES_WITHOUT_HEADER = {0x32, 0x36, 0x44};
  private static final int[] LEAVES_WITH_ONLY_THE_HEADER = {-1, 0x54, 0x60};

  public static final class Entry {
    public final byte[] key;
    public final byte[] payload;

    public Entry(byte[] key, byte[] payload) {
      this.key = key;
      this.payload = payload;
    }
  }

  private final List<Entry> entries;
  private final boolean isReversed;
  private final ByteArrayOutputStream out = new ByteArrayOutputStream(256);

  private OnDiskTrieImmediateWriter(List<Entry> entries, boolean isReversed) {
    this.entries = new ArrayList<>(entries);
    this.entries.sort((a, b) -> compareUnsigned(a.key, b.key));
    this.isReversed = isReversed;
  }

  public static byte[] write(List<Entry> entries) {
    return write(entries, false);
  }

  /** @param isReversed whether to write the children of a node from the last to the first. */
  public static byte[] write(List<Entry> entries, boolean isReversed) {
    OnDiskTrieImmediateWriter writer = new OnDiskTrieImmediateWriter(entries, isReversed);
    writer.writeNode(0, entries.size(), 0);
    return writer.out.toByteArray();
  }

  /** Writes the node with the entries {@code [from, to)}, whose keys share {@code depth} bytes. */
  private void writeNode(int from, int to, int depth) {
    Entry first = entries.get(from);
    if (to - from == 1) {
      writeLeaf(first, depth);
      return;
    }
    if (first.key.length == depth) {
      writeChildren(from + 1, to, depth);
      out.write(first.payload, 0, first.payload.length);
      writeReversedUnsignedVInt(first.payload.length, out);
      out.write(0xF5);
      return;
    }
    int end = depth;
    byte[] last = entries.get(to - 1).key;
    while (end < first.key.length && first.key[end] == last[end]) {
      end++;
    }
    if (end == depth) {
      writeChildren(from, to, depth);
    } else {
      writeNode(from, to, end);
      writeChain(first.key, depth, end);
    }
  }

  private void writeChildren(int from, int to, int depth) {
    List<Integer> starts = new ArrayList<>();
    for (int i = from; i < to; i++) {
      if (i == from || entries.get(i).key[depth] != entries.get(i - 1).key[depth]) {
        starts.add(i);
      }
    }
    int count = starts.size();
    starts.add(to);
    int[] ends = new int[count];
    for (int i = 0; i < count; i++) {
      int child = isReversed ? count - 1 - i : i;
      writeNode(starts.get(child), starts.get(child + 1), depth + 1);
      ends[child] = out.size();
    }
    if (count == 1) {
      writeChain(entries.get(from).key, depth, depth + 1);
    } else if (count <= MAX_SPARSE_CHILDREN) {
      writeSparse(starts, ends, depth);
    } else {
      writeBitmap(starts, ends, depth);
    }
  }

  private void writeSparse(List<Integer> starts, int[] ends, int depth) {
    int count = ends.length;
    int largest = 0;
    for (int i = 1; i < count; i++) {
      largest = Math.max(largest, Math.abs(ends[i] - ends[i - 1]));
    }
    int bytes = bytesFor(largest);
    for (int i = count - 1; i > 0; i--) {
      writeLittleEndian(Math.abs(ends[i] - ends[i - 1]), bytes);
    }
    for (int i = count - 1; i >= 0; i--) {
      out.write(entries.get(starts.get(i)).key[depth]);
    }
    int extra = count - 2;
    if (bytes > 2) {
      out.write(extra);
      out.write(0xC0 | (isReversed ? 0 : 0x02) | (bytes - 3));
    } else {
      if (extra >= 0x0F) {
        out.write(extra);
      }
      out.write(0x80 | (isReversed ? 0 : 0x20) | (bytes - 1) << 4 | Math.min(extra, 0x0F));
    }
  }

  private void writeBitmap(List<Integer> starts, int[] ends, int depth) {
    int count = ends.length;
    if (!isReversed) {
      int distance = out.size() - ends[0];
      writeLittleEndian(distance, bytesFor(distance));
      out.write(0xF8 | (bytesFor(distance) - 1));
    }
    int base = out.size();
    int bytes = bytesFor(base - Math.min(ends[0], ends[count - 1]));
    byte[] bitmap = new byte[32];
    for (int i = count - 1; i >= 0; i--) {
      if (i > 0) {
        writeLittleEndian(base - ends[i], bytes);
      }
      int transition = entries.get(starts.get(i)).key[depth] & 0xFF;
      bitmap[31 - transition / 8] |= (byte) (1 << transition % 8);
    }
    out.write(bitmap, 0, bitmap.length);
    out.write(0xE0 | (bytes - 1));
  }

  private void writeLeaf(Entry entry, int depth) {
    byte[] payload = entry.payload;
    byte[] key = entry.key;
    boolean omitsHeader = payload[0] == 0x48;
    int skipped = omitsHeader ? 1 : 0;
    int length = payload.length - skipped;
    out.write(payload, skipped, length);
    if (depth == key.length && length <= 0x0F) {
      out.write((omitsHeader ? 0x10 : 0) + length);
      return;
    }
    int omitted = 0;
    if (key.length > depth && key[key.length - 1] == 0x38) {
      omitted = key.length > depth + 1 && key[key.length - 2] == 0 ? 2 : 1;
    }
    int[] kind = omitsHeader ? LEAVES_WITHOUT_HEADER : WHOLE_LEAVES;
    if (omitsHeader && length == 0 && omitted > 0) {
      kind = LEAVES_WITH_ONLY_THE_HEADER;
    } else {
      writeReversedUnsignedVInt(length, out);
    }
    int end = key.length - omitted;
    int start = Math.max(depth, end - MAX_LEAF_PATH_LENGTH);
    out.write(key, start, end - start);
    int first = kind[omitted];
    int lengthsInCode = nextKind(first) - first - 1;
    if (end - start >= lengthsInCode) {
      out.write(end - start);
    }
    out.write(first + Math.min(end - start, lengthsInCode));
    writeChain(key, depth, start);
  }

  private static int nextKind(int first) {
    int next = 0x70;
    for (int[] kinds : new int[][] {WHOLE_LEAVES, LEAVES_WITHOUT_HEADER, {0x54, 0x60}}) {
      for (int other : kinds) {
        if (other > first) {
          next = Math.min(next, other);
        }
      }
    }
    return next;
  }

  private void writeChain(byte[] key, int from, int to) {
    while (to > from) {
      int start = Math.max(from, to - MAX_CHAIN_LENGTH);
      int extra = to - start - 1;
      out.write(key, start, to - start);
      if (extra >= 0x0F) {
        out.write(extra);
      }
      out.write(0x70 | Math.min(extra, 0x0F));
      to = start;
    }
  }

  private void writeLittleEndian(int value, int bytes) {
    for (int i = 0; i < bytes; i++) {
      out.write(value >>> 8 * i);
    }
  }

  static void writeReversedUnsignedVInt(long value, ByteArrayOutputStream out) {
    int size = VIntCoding.computeUnsignedVIntSize(value);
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

  private static int bytesFor(int value) {
    return Math.max(1, (39 - Integer.numberOfLeadingZeros(value)) / 8);
  }

  private static int compareUnsigned(byte[] a, byte[] b) {
    for (int i = 0; i < Math.min(a.length, b.length); i++) {
      if (a[i] != b[i]) {
        return (a[i] & 0xFF) - (b[i] & 0xFF);
      }
    }
    return a.length - b.length;
  }
}
