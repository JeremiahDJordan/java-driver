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

import java.util.Arrays;

/**
 * Iterative zero-copy cursor over the tries of {@code TRIE_ROWS} segments, in forward or reversed
 * order.
 *
 * <p>A node ends with its code, which says what comes before it:
 *
 * <pre>
 * 00-1F  leaf          payload
 * 20-6F  leaf          payload, reversed vint payload length, path
 * 70-7F  chain         transitions
 * 80-C3  sparse        distances between the ends of the children, transitions
 * E0-E7  bitmap        pointers, 32 bytes with a bit for each transition
 * E8-EF  dense         256 pointers
 * F4-F5  prefix        payload, reversed vint payload length
 * F8-FF  relay         distance to the node it stands for
 * </pre>
 *
 * Unless they have a distance or pointer, children end where the bytes of their parent start.
 */
public final class OnDiskTrieCursor {

  private static final int PREFIX_WITHOUT_CHILD = 0xF4;
  private static final int PREFIX_WITH_CHILD = 0xF5;

  private static final int KIND_LEAF = 0;
  private static final int KIND_PATH_LEAF = 1;
  private static final int KIND_CHAIN = 2;
  private static final int KIND_SPARSE = 3;
  private static final int KIND_UNUSED = 4;
  private static final int KIND_BITMAP = 5;
  private static final int KIND_DENSE = 6;
  private static final int KIND_PREFIX = 7;
  private static final int KIND_RELAY = 8;

  private static final byte[] KIND_TABLE = new byte[256];

  /** The first byte of a payload that a leaf can leave out: a cell with the times of its row. */
  private static final int OMITTED_HEADER = 0x48;

  /** The first byte of a whole complex column, whose node has no children, is not below this. */
  private static final int FIRST_PACKED_HEADER = 0x80;

  // What the code of a leaf with a path stands for: the length of the path in the low byte, and the
  // number of bytes at the end of the path that are left out in the two bits above it.
  private static final int FIRST_PATH_LEAF = 0x20;
  private static final int PATH_LENGTH_IN_BYTE = 0xFF;
  private static final int TERMINATOR_SHIFT = 8;
  private static final int TERMINATOR_MASK = 3;
  private static final int OMITS_HEADER = 1 << 10;
  private static final int HAS_PAYLOAD_LENGTH = 1 << 11;
  private static final short[] PATH_LEAVES = new short[0x70 - FIRST_PATH_LEAF];

  static {
    Arrays.fill(KIND_TABLE, 0x00, 0x20, (byte) KIND_LEAF);
    Arrays.fill(KIND_TABLE, 0x20, 0x70, (byte) KIND_PATH_LEAF);
    Arrays.fill(KIND_TABLE, 0x70, 0x80, (byte) KIND_CHAIN);
    Arrays.fill(KIND_TABLE, 0x80, 0xC4, (byte) KIND_SPARSE);
    Arrays.fill(KIND_TABLE, 0xC4, 0xE0, (byte) KIND_UNUSED);
    Arrays.fill(KIND_TABLE, 0xE0, 0xE8, (byte) KIND_BITMAP);
    Arrays.fill(KIND_TABLE, 0xE8, 0xF0, (byte) KIND_DENSE);
    Arrays.fill(KIND_TABLE, 0xF0, 0xF8, (byte) KIND_PREFIX);
    Arrays.fill(KIND_TABLE, 0xF8, 0x100, (byte) KIND_RELAY);

    fillPathLeaves(0x20, 0x23, 0, HAS_PAYLOAD_LENGTH);
    fillPathLeaves(0x24, 0x29, 1, HAS_PAYLOAD_LENGTH);
    fillPathLeaves(0x2A, 0x31, 2, HAS_PAYLOAD_LENGTH);
    fillPathLeaves(0x32, 0x35, 0, HAS_PAYLOAD_LENGTH | OMITS_HEADER);
    fillPathLeaves(0x36, 0x43, 1, HAS_PAYLOAD_LENGTH | OMITS_HEADER);
    fillPathLeaves(0x44, 0x53, 2, HAS_PAYLOAD_LENGTH | OMITS_HEADER);
    fillPathLeaves(0x54, 0x5F, 1, OMITS_HEADER);
    fillPathLeaves(0x60, 0x6F, 2, OMITS_HEADER);
  }

  /** The codes of a range stand for the lengths from 0, the last one for a length in a byte. */
  private static void fillPathLeaves(int first, int last, int terminatorLength, int flags) {
    for (int code = first; code <= last; code++) {
      int length = code < last ? code - first : PATH_LENGTH_IN_BYTE;
      PATH_LEAVES[code - FIRST_PATH_LEAF] =
          (short) (flags | terminatorLength << TERMINATOR_SHIFT | length);
    }
  }

  private final byte[] buf;
  private final boolean reverse;

  private byte[] path = new byte[128];
  private int pathLen = 0;
  private int sharedLen = 0;

  // The first byte of the payload, or -1 if the node has none, and where the rest of it is.
  private int payloadHeader = -1;
  private int payloadStart = 0;
  private int payloadLen = 0;

  // The node whose children are visited, if nodePostCodePos is not -1. That is where the
  // transitions of a chain or sparse node end, and the position of the code for the others.
  private int nodePostCodePos = -1;
  private int nodeCode = 0;
  private int nodeNextIndex = 0;
  private int nodeExtra = 0;
  // The index of the next child of a bitmap node, or where the next child of a sparse node ends.
  private int nodeNextChild = 0;

  private int[] stDepth = new int[16];
  private int[] stPostCodePos = new int[16];
  private int[] stNodeCode = new int[16];
  private int[] stNextIndex = new int[16];
  private int[] stExtra = new int[16];
  private int[] stNextChild = new int[16];
  private int stackSize = 0;

  private boolean exhausted;
  private boolean beforeFirst = true;
  private long remainingSteps;

  public OnDiskTrieCursor(byte[] buf, int rootPos, boolean reverse) {
    this.buf = buf;
    this.reverse = reverse;
    this.remainingSteps = buf == null ? 64L : (long) buf.length * 4L + 64L;
    if (buf == null || buf.length == 0) {
      if (rootPos != 0) {
        throw new IllegalArgumentException("Non-zero rootPos on empty trie buffer: " + rootPos);
      }
      this.exhausted = true;
    } else if (rootPos == 0) {
      this.exhausted = true;
    } else if (rootPos < 0 || rootPos > buf.length) {
      throw new IllegalArgumentException(
          "Out-of-bounds trie rootPos " + rootPos + " for buffer length " + buf.length);
    } else {
      loadNode(rootPos);
    }
  }

  /** Advances to the next node carrying a payload. Returns {@code true} if one was found. */
  public boolean nextPayload() {
    if (exhausted) {
      return false;
    }
    sharedLen = pathLen;
    if (beforeFirst) {
      beforeFirst = false;
      if (payloadHeader >= 0) {
        return true;
      }
    }
    while (advanceStep()) {
      if (payloadHeader >= 0) {
        return true;
      }
    }
    return false;
  }

  public byte[] pathBytes() {
    return path;
  }

  public int pathLength() {
    return pathLen;
  }

  /** Returns how much of the current path is unchanged since the previous payload. */
  public int sharedLength() {
    return sharedLen;
  }

  public byte[] backingBuffer() {
    return buf;
  }

  /**
   * Returns the first byte of the payload, which is not in the buffer if the leaf leaves it out.
   */
  public int payloadHeader() {
    return payloadHeader;
  }

  /** Returns where the rest of the payload starts. */
  public int payloadStart() {
    return payloadStart;
  }

  /** Returns the length of the payload after its first byte. */
  public int payloadLength() {
    return payloadLen;
  }

  private void setPayload(int start, int len, boolean omitsHeader) {
    if (len < 0 || start < 0) {
      throw new IllegalArgumentException("Truncated payload of " + len + " bytes at " + start);
    }
    if (omitsHeader) {
      payloadHeader = OMITTED_HEADER;
      payloadStart = start;
      payloadLen = len;
      return;
    }
    if (len == 0) {
      throw new IllegalArgumentException("Empty payload at " + start);
    }
    payloadHeader = buf[start] & 0xFF;
    payloadStart = start + 1;
    payloadLen = len - 1;
  }

  private void ensurePathCapacity(int needed) {
    if (needed > path.length) {
      path = Arrays.copyOf(path, Math.max(needed, path.length * 2));
    }
  }

  private void pushBacktrack(
      int depth, int postCodePos, int code, int nextIdx, int extra, int nextChild) {
    if (stackSize == stDepth.length) {
      int n = stackSize * 2;
      stDepth = Arrays.copyOf(stDepth, n);
      stPostCodePos = Arrays.copyOf(stPostCodePos, n);
      stNodeCode = Arrays.copyOf(stNodeCode, n);
      stNextIndex = Arrays.copyOf(stNextIndex, n);
      stExtra = Arrays.copyOf(stExtra, n);
      stNextChild = Arrays.copyOf(stNextChild, n);
    }
    stDepth[stackSize] = depth;
    stPostCodePos[stackSize] = postCodePos;
    stNodeCode[stackSize] = code;
    stNextIndex[stackSize] = nextIdx;
    stExtra[stackSize] = extra;
    stNextChild[stackSize] = nextChild;
    stackSize++;
  }

  private void loadNode(int endPos) {
    payloadHeader = -1;
    boolean sawPrefix = false;
    while (true) {
      if (endPos <= 0 || endPos > buf.length) {
        throw new IllegalArgumentException("Corrupt trie node end position: " + endPos);
      }
      int pcp = endPos - 1;
      int code = buf[pcp] & 0xFF;
      int kind = KIND_TABLE[code];

      if (kind == KIND_RELAY) {
        countStep();
        int bpp = (code & 0x07) + 1;
        long delta = readSizedInt(buf, pcp, bpp);
        endPos = checkedTargetPos(pcp - bpp, delta, endPos);
        continue;
      }

      if (kind == KIND_LEAF || kind == KIND_PATH_LEAF) {
        if (sawPrefix) {
          throw new IllegalArgumentException("Leaf node below a PREFIX node at " + pcp);
        }
        if (kind == KIND_LEAF) {
          int len = code & 0x0F;
          setPayload(pcp - len, len, code >= 0x10);
        } else {
          loadPathLeaf(code, pcp);
        }
        nodePostCodePos = -1;
        return;
      }

      if (kind == KIND_PREFIX) {
        if (sawPrefix) {
          throw new IllegalArgumentException("Chained PREFIX nodes are invalid at " + pcp);
        }
        sawPrefix = true;
        if (code != PREFIX_WITHOUT_CHILD && code != PREFIX_WITH_CHILD) {
          throw new IllegalArgumentException(
              "Invalid PREFIX node 0x" + Integer.toHexString(code) + " at " + pcp);
        }
        int vintLen = readReversedVIntLength(buf, pcp);
        int len = readReversedVInt32(buf, pcp, vintLen);
        int pos = checkedSub(pcp, vintLen, len);
        setPayload(pos, len, false);
        if (code == PREFIX_WITHOUT_CHILD) {
          nodePostCodePos = -1;
          return;
        }
        if (payloadHeader >= FIRST_PACKED_HEADER) {
          throw new IllegalArgumentException("Children below packed cells at " + pcp);
        }
        if (pos <= 0 || pos >= endPos) {
          throw new IllegalArgumentException("Corrupt PREFIX child pointer: " + pos);
        }
        endPos = pos;
        continue;
      }

      if (kind == KIND_UNUSED) {
        throw new IllegalArgumentException(
            "Unknown trie node 0x" + Integer.toHexString(code) + " at " + pcp);
      }

      nodePostCodePos = pcp;
      nodeCode = code;
      if (kind == KIND_CHAIN) {
        int extra = code & 0x0F;
        if (extra == 0x0F) {
          extra = readUnsignedByte(--nodePostCodePos);
        }
        nodeNextIndex = extra + 1;
        if (nodeNextIndex >= nodePostCodePos) {
          throw new IllegalArgumentException("Truncated CHAIN node length: " + nodeNextIndex);
        }
      } else if (kind == KIND_SPARSE) {
        loadSparse(code);
      } else if (kind == KIND_BITMAP) {
        if (pcp < 32) {
          throw new IllegalArgumentException("Truncated BITMAP node");
        }
        int count = bitmapCardinality(buf, pcp);
        int bpp = (code & 7) + 1;
        if (count <= 0 || 32L + (long) (count - 1) * bpp > pcp) {
          throw new IllegalArgumentException("Truncated BITMAP pointer table");
        }
        nodeExtra = count;
        nodeNextIndex = findNextBitmapTransition(buf, pcp, reverse ? 255 : 0, reverse);
        nodeNextChild = reverse ? (count - 1) : 0;
      } else if (kind == KIND_DENSE) {
        int bpp = (code & 7) + 1;
        if (256 * bpp > pcp) {
          throw new IllegalArgumentException("Truncated DENSE node");
        }
        nodeNextIndex = findNextDenseTransition(buf, pcp, code, reverse ? 255 : 0, reverse);
        if (nodeNextIndex < 0 || nodeNextIndex > 255) {
          throw new IllegalArgumentException("Empty DENSE node with no children");
        }
      }
      return;
    }
  }

  /** Loads a leaf that has the end of the path that leads to it. */
  private void loadPathLeaf(int code, int pcp) {
    int info = PATH_LEAVES[code - FIRST_PATH_LEAF];
    int pos = pcp;
    int stored = info & PATH_LENGTH_IN_BYTE;
    if (stored == PATH_LENGTH_IN_BYTE) {
      stored = readUnsignedByte(--pos);
    }
    pos -= stored;
    if (pos < 0) {
      throw new IllegalArgumentException("Truncated leaf path length: " + stored);
    }
    int terminator = (info >> TERMINATOR_SHIFT) & TERMINATOR_MASK;
    ensurePathCapacity(pathLen + stored + terminator);
    System.arraycopy(buf, pos, path, pathLen, stored);
    pathLen += stored;
    if (terminator == 2) {
      path[pathLen++] = ByteComparableCodec.ESCAPE;
    }
    if (terminator > 0) {
      path[pathLen++] = ByteComparableCodec.TERMINATOR;
    }

    int len = 0;
    if ((info & HAS_PAYLOAD_LENGTH) != 0) {
      int vintLen = readReversedVIntLength(buf, pos);
      len = readReversedVInt32(buf, pos, vintLen);
      pos -= vintLen;
    }
    setPayload(pos - len, len, (info & OMITS_HEADER) != 0);
  }

  /**
   * Loads a sparse node, whose child {@code i} ends at a distance from where child {@code i - 1}
   * does. The last child is next to the node, or the first one if the trie was written in reverse.
   */
  private void loadSparse(int code) {
    boolean isWide = code >= 0xC0;
    int extra = isWide ? 0x0F : code & 0x0F;
    if (extra == 0x0F) {
      extra = readUnsignedByte(--nodePostCodePos);
    }
    int count = extra + 2;
    int base = nodePostCodePos - count - (count - 1) * sparseDistanceBytes(code);
    if (base <= 0) {
      throw new IllegalArgumentException("Truncated SPARSE node");
    }
    nodeExtra = count;
    nodeNextIndex = reverse ? (count - 1) : 0;
    nodeNextChild = base;
    if (isLastChildNear(code) != reverse) {
      long total = 0;
      for (int i = 1; i < count; i++) {
        total += sparseDistance(code, i);
      }
      nodeNextChild = checkedTargetPos(base, total, nodePostCodePos);
    }
  }

  private static int sparseDistanceBytes(int code) {
    return code >= 0xC0 ? (code & 1) + 3 : ((code >> 4) & 1) + 1;
  }

  private static boolean isLastChildNear(int code) {
    return (code & (code >= 0xC0 ? 0x02 : 0x20)) != 0;
  }

  /** Returns the distance between the ends of the children {@code i - 1} and {@code i}. */
  private long sparseDistance(int code, int i) {
    int bytes = sparseDistanceBytes(code);
    return readSizedInt(buf, nodePostCodePos - nodeExtra - (i - 1) * bytes, bytes);
  }

  private int readUnsignedByte(int pos) {
    if (pos < 0) {
      throw new IllegalArgumentException("Truncated trie node");
    }
    return buf[pos] & 0xFF;
  }

  private void countStep() {
    if (--remainingSteps < 0) {
      throw new IllegalArgumentException("Trie cursor exceeded linear step budget");
    }
  }

  private boolean advanceStep() {
    countStep();
    if (nodePostCodePos >= 0) {
      if (descendFromCurrent()) {
        return true;
      }
    }
    while (stackSize > 0) {
      stackSize--;
      pathLen = stDepth[stackSize];
      sharedLen = Math.min(sharedLen, pathLen);
      nodePostCodePos = stPostCodePos[stackSize];
      nodeCode = stNodeCode[stackSize];
      nodeNextIndex = stNextIndex[stackSize];
      nodeExtra = stExtra[stackSize];
      nodeNextChild = stNextChild[stackSize];
      if (descendFromCurrent()) {
        return true;
      }
    }
    exhausted = true;
    payloadHeader = -1;
    return false;
  }

  private boolean descendFromCurrent() {
    int pcp = nodePostCodePos;
    int code = nodeCode;
    int kind = KIND_TABLE[code];

    if (kind == KIND_CHAIN) {
      int start = pcp - nodeNextIndex;
      ensurePathCapacity(pathLen + nodeNextIndex);
      System.arraycopy(buf, start, path, pathLen, nodeNextIndex);
      pathLen += nodeNextIndex;
      loadNode(start);
      return true;
    }

    if (kind == KIND_SPARSE) {
      int count = nodeExtra;
      int idx = nodeNextIndex;
      int childEnd = nodeNextChild;
      int nextIdx = reverse ? (idx - 1) : (idx + 1);
      if (nextIdx >= 0 && nextIdx < count) {
        long distance = sparseDistance(code, Math.max(idx, nextIdx));
        long nextChild =
            isLastChildNear(code) != reverse ? childEnd + distance : childEnd - distance;
        if (nextChild <= 0 || nextChild >= pcp) {
          throw new IllegalArgumentException("Out-of-bounds trie child: " + nextChild);
        }
        pushBacktrack(pathLen, pcp, code, nextIdx, count, (int) nextChild);
      }
      ensurePathCapacity(pathLen + 1);
      path[pathLen++] = buf[pcp - 1 - idx];
      loadNode(childEnd);
      return true;
    }

    if (kind == KIND_BITMAP) {
      int trans = nodeNextIndex;
      if (trans < 0 || trans > 255) {
        nodePostCodePos = -1;
        return false;
      }
      int count = nodeExtra;
      int childIdx = nodeNextChild;
      int nextTrans =
          findNextBitmapTransition(buf, pcp, reverse ? (trans - 1) : (trans + 1), reverse);
      if (nextTrans >= 0 && nextTrans <= 255) {
        pushBacktrack(
            pathLen, pcp, code, nextTrans, count, reverse ? (childIdx - 1) : (childIdx + 1));
      }
      ensurePathCapacity(pathLen + 1);
      path[pathLen++] = (byte) trans;

      int bpp = (code & 7) + 1;
      int base = pcp - 32 - (count - 1) * bpp;
      long delta = childIdx == 0 ? 0L : readSizedInt(buf, pcp - 32 - (childIdx - 1) * bpp, bpp);
      loadNode(checkedTargetPos(base, delta, pcp + 1));
      return true;
    }

    if (kind == KIND_DENSE) {
      int trans = nodeNextIndex;
      if (trans < 0 || trans > 255) {
        nodePostCodePos = -1;
        return false;
      }
      int nextTrans =
          findNextDenseTransition(buf, pcp, code, reverse ? (trans - 1) : (trans + 1), reverse);
      if (nextTrans >= 0 && nextTrans <= 255) {
        pushBacktrack(pathLen, pcp, code, nextTrans, 0, 0);
      }
      ensurePathCapacity(pathLen + 1);
      path[pathLen++] = (byte) trans;

      int bpp = (code & 7) + 1;
      int base = pcp - 256 * bpp;
      long delta = readSizedInt(buf, pcp - trans * bpp, bpp);
      loadNode(checkedTargetPos(base, delta, pcp + 1));
      return true;
    }

    nodePostCodePos = -1;
    return false;
  }

  private static int checkedTargetPos(int base, long delta, int currentEndPos) {
    if (base <= 0 || delta < 0 || delta >= base) {
      throw new IllegalArgumentException(
          "Out-of-bounds trie child pointer: base=" + base + ", delta=" + delta);
    }
    int nextEndPos = (int) (base - delta);
    if (nextEndPos <= 0 || nextEndPos >= currentEndPos) {
      throw new IllegalArgumentException(
          "Non-monotonic trie child pointer: next=" + nextEndPos + ", current=" + currentEndPos);
    }
    return nextEndPos;
  }

  private static int checkedSub(int pos, int vintLen, int payloadLen) {
    long total = (long) vintLen + (long) payloadLen;
    if (payloadLen < 0 || total > pos) {
      throw new IllegalArgumentException(
          "Truncated PREFIX payload: pos=" + pos + ", vintLen=" + vintLen + ", len=" + payloadLen);
    }
    return (int) (pos - total);
  }

  static int readReversedVIntLength(byte[] buf, int pos) {
    if (pos <= 0 || pos > buf.length) {
      throw new IllegalArgumentException("Truncated reversed vint at pos=" + pos);
    }
    int firstByte = buf[pos - 1];
    if (firstByte >= 0) {
      return 1;
    }
    int len = Integer.numberOfLeadingZeros(~(firstByte << 24)) + 1;
    if (len > 9 || len > pos) {
      throw new IllegalArgumentException("Invalid or truncated reversed vint length: " + len);
    }
    return len;
  }

  static int readReversedVInt32(byte[] buf, int pos, int vintLen) {
    if (vintLen <= 0 || vintLen > 9 || vintLen > pos) {
      throw new IllegalArgumentException("Invalid reversed vint length: " + vintLen);
    }
    long val;
    if (vintLen == 9) {
      val = readSizedInt(buf, pos - 1, 8);
    } else {
      val = readSizedInt(buf, pos, vintLen) & ((1L << (vintLen * 7)) - 1L);
    }
    if (val < 0 || val > Integer.MAX_VALUE) {
      throw new IllegalArgumentException("Corrupt reversed vint length: " + val);
    }
    return (int) val;
  }

  static long readSizedInt(byte[] buf, int pos, int bytes) {
    if (bytes <= 0 || bytes > 8 || bytes > pos || pos > buf.length) {
      throw new IllegalArgumentException(
          "Out-of-bounds sized int read: pos=" + pos + ", bytes=" + bytes);
    }
    long v = 0L;
    for (int i = 0; i < bytes; i++) {
      v = (v << 8) | (buf[pos - 1 - i] & 0xFFL);
    }
    return v;
  }

  private static int bitmapCardinality(byte[] buf, int pcp) {
    int bits = 0;
    for (int i = 0; i < 32; i++) {
      bits += Integer.bitCount(buf[pcp - 1 - i] & 0xFF);
    }
    return bits;
  }

  private static int findNextBitmapTransition(byte[] buf, int pcp, int start, boolean reverse) {
    if (start < 0 || start > 255) {
      return start;
    }
    if (!reverse) {
      int i = start >> 3;
      int rem = start & 7;
      int b = (buf[pcp - 1 - i] & 0xFF) & (~((1 << rem) - 1));
      while (true) {
        int tz = Integer.numberOfTrailingZeros(b);
        if (tz < 8) {
          return (i << 3) + tz;
        }
        if (++i == 32) {
          return 256;
        }
        b = buf[pcp - 1 - i] & 0xFF;
      }
    } else {
      int i = start >> 3;
      int rem = start & 7;
      int b = (buf[pcp - 1 - i] & 0xFF) & ((1 << (rem + 1)) - 1);
      while (true) {
        int lz = Integer.numberOfLeadingZeros(b);
        if (lz < 32) {
          return (i << 3) + (31 - lz);
        }
        if (--i < 0) {
          return -1;
        }
        b = buf[pcp - 1 - i] & 0xFF;
      }
    }
  }

  private static int findNextDenseTransition(
      byte[] buf, int pcp, int code, int start, boolean reverse) {
    int bpp = (code & 7) + 1;
    long notPresent = bpp == 8 ? -1L : (1L << (bpp * 8)) - 1L;
    int idx = start;
    while (idx >= 0 && idx <= 255) {
      if (readSizedInt(buf, pcp - idx * bpp, bpp) != notPresent) {
        return idx;
      }
      idx += reverse ? -1 : 1;
    }
    return idx;
  }
}
