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
 * Iterative zero-copy cursor over Cassandra's {@code OnDiskTrie} / {@code OnDiskDeletionAwareTrie}
 * byte array format (supporting {@code LEAF}, {@code CHAIN}, {@code SPARSE}, {@code BITMAP}, {@code
 * DENSE}, {@code PREFIX}, and {@code RELAY} nodes in forward or reversed order).
 */
public final class OnDiskTrieCursor {

  private static final int PREFIX_HAS_CHILD = 0x01;
  private static final int PREFIX_HAS_ASCENT_CONTENT = 0x02;
  private static final int PREFIX_HAS_DESCENT_CONTENT = 0x04;

  private static final int KIND_LEAF = 0;
  private static final int KIND_CHAIN = 1;
  private static final int KIND_SPARSE = 2;
  private static final int KIND_BITMAP = 3;
  private static final int KIND_DENSE = 4;
  private static final int KIND_PREFIX = 5;
  private static final int KIND_RELAY = 6;

  private static final int[] KIND_TABLE = new int[32];

  static {
    for (int i = 0; i < 8; i++) KIND_TABLE[i] = KIND_LEAF;
    for (int i = 8; i < 16; i++) KIND_TABLE[i] = KIND_CHAIN;
    for (int i = 16; i < 28; i++) KIND_TABLE[i] = KIND_SPARSE;
    KIND_TABLE[28] = KIND_BITMAP;
    KIND_TABLE[29] = KIND_DENSE;
    KIND_TABLE[30] = KIND_PREFIX;
    KIND_TABLE[31] = KIND_RELAY;
  }

  private final byte[] buf;
  private final boolean reverse;

  private byte[] path = new byte[128];
  private int pathLen = 0;
  private int sharedLen = 0;

  private int payloadStart = -1;
  private int payloadLen = 0;

  private int nodePostCodePos = -1;
  private int nodeCode = 0;
  private int nodeNextIndex = 0;
  private int nodeExtra = 0;
  private int nodeBitmapChildIdx = 0;

  private int[] stDepth = new int[64];
  private int[] stPostCodePos = new int[64];
  private int[] stNodeCode = new int[64];
  private int[] stNextIndex = new int[64];
  private int[] stExtra = new int[64];
  private int[] stBitmapChildIdx = new int[64];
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

  private OnDiskTrieCursor(
      byte[] buf, int chainPcp, int chainCode, int chainRemaining, boolean reverse) {
    this.buf = buf;
    this.reverse = reverse;
    this.remainingSteps = buf == null ? 64L : (long) buf.length * 4L + 64L;
    this.nodePostCodePos = chainPcp;
    this.nodeCode = chainCode;
    this.nodeNextIndex = chainRemaining;
  }

  /**
   * Returns a cursor positioned on the child reached by following the single transition byte {@code
   * firstByte} from {@code rootPos}, or {@code null} if that transition does not exist.
   */
  public static OnDiskTrieCursor openChild(
      byte[] buf, int rootPos, int firstByte, boolean reverse) {
    if (buf == null || buf.length == 0) {
      if (rootPos != 0) {
        throw new IllegalArgumentException("Non-zero rootPos on empty trie buffer: " + rootPos);
      }
      return null;
    }
    if (rootPos == 0) {
      return null;
    }
    if (rootPos < 0 || rootPos > buf.length) {
      throw new IllegalArgumentException(
          "Out-of-bounds trie rootPos " + rootPos + " for buffer length " + buf.length);
    }
    int targetByte = firstByte & 0xFF;
    int endPos = rootPos;
    boolean sawPrefix = false;
    while (true) {
      if (endPos <= 0 || endPos > buf.length) {
        throw new IllegalArgumentException("Corrupt trie node end position: " + endPos);
      }
      int pcp = endPos - 1;
      int code = buf[pcp] & 0xFF;
      int kind = KIND_TABLE[code >> 3];

      if (kind == KIND_RELAY) {
        int bpp = (code & 7) + 1;
        long delta = readSizedInt(buf, pcp, bpp);
        endPos = checkedTargetPos(pcp - bpp, delta, endPos);
        continue;
      }
      if (kind == KIND_PREFIX) {
        if (sawPrefix) {
          throw new IllegalArgumentException("Chained PREFIX nodes are invalid at " + pcp);
        }
        sawPrefix = true;
        boolean hasDescent = (code & PREFIX_HAS_DESCENT_CONTENT) != 0;
        boolean hasAscent = (code & PREFIX_HAS_ASCENT_CONTENT) != 0;
        boolean hasChild = (code & PREFIX_HAS_CHILD) != 0;
        if (!hasDescent && !hasAscent) {
          throw new IllegalArgumentException(
              "Invalid PREFIX node without content: 0x" + Integer.toHexString(code));
        }
        if (!hasChild) {
          return null;
        }
        int pos = pcp;
        if (hasDescent) {
          int vl = readReversedVIntLength(buf, pos);
          int len = readReversedVInt32(buf, pos, vl);
          pos = checkedSub(pos, vl, len);
        }
        if (hasAscent) {
          int vl = readReversedVIntLength(buf, pos);
          int len = readReversedVInt32(buf, pos, vl);
          pos = checkedSub(pos, vl, len);
        }
        if (pos <= 0 || pos >= endPos) {
          throw new IllegalArgumentException("Corrupt PREFIX child pointer: " + pos);
        }
        endPos = pos;
        continue;
      }
      if (kind == KIND_LEAF) {
        return null;
      }
      if (kind == KIND_CHAIN) {
        int len = (code & 63) + 1;
        if (len >= pcp) {
          throw new IllegalArgumentException("Truncated CHAIN node length: " + len);
        }
        int first = buf[pcp - 1] & 0xFF;
        if (first != targetByte) {
          return null;
        }
        if (len == 1) {
          return new OnDiskTrieCursor(buf, pcp - 1, reverse);
        }
        return new OnDiskTrieCursor(buf, pcp - 1, 0x40 | (len - 2), len - 1, reverse);
      }
      int childPos = findChildInBranch(buf, endPos, pcp, code, kind, targetByte);
      return childPos <= 0 ? null : new OnDiskTrieCursor(buf, childPos, reverse);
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
      if (payloadStart >= 0) {
        return true;
      }
    }
    while (advanceStep()) {
      if (payloadStart >= 0) {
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

  public int payloadStart() {
    return payloadStart;
  }

  public int payloadLength() {
    return payloadLen;
  }

  private void ensurePathCapacity(int needed) {
    if (needed > path.length) {
      path = Arrays.copyOf(path, Math.max(needed, path.length * 2));
    }
  }

  private void pushBacktrack(
      int depth, int postCodePos, int code, int nextIdx, int extra, int bitmapChildIdx) {
    if (stackSize == stDepth.length) {
      int n = stackSize * 2;
      stDepth = Arrays.copyOf(stDepth, n);
      stPostCodePos = Arrays.copyOf(stPostCodePos, n);
      stNodeCode = Arrays.copyOf(stNodeCode, n);
      stNextIndex = Arrays.copyOf(stNextIndex, n);
      stExtra = Arrays.copyOf(stExtra, n);
      stBitmapChildIdx = Arrays.copyOf(stBitmapChildIdx, n);
    }
    stDepth[stackSize] = depth;
    stPostCodePos[stackSize] = postCodePos;
    stNodeCode[stackSize] = code;
    stNextIndex[stackSize] = nextIdx;
    stExtra[stackSize] = extra;
    stBitmapChildIdx[stackSize] = bitmapChildIdx;
    stackSize++;
  }

  private void loadNode(int endPos) {
    payloadStart = -1;
    payloadLen = 0;
    boolean sawPrefix = false;
    while (true) {
      if (endPos <= 0 || endPos > buf.length) {
        throw new IllegalArgumentException("Corrupt trie node end position: " + endPos);
      }
      int pcp = endPos - 1;
      int code = buf[pcp] & 0xFF;
      int kind = KIND_TABLE[code >> 3];

      if (kind == KIND_RELAY) {
        int bpp = (code & 0x07) + 1;
        long delta = readSizedInt(buf, pcp, bpp);
        endPos = checkedTargetPos(pcp - bpp, delta, endPos);
        continue;
      }

      if (kind == KIND_LEAF) {
        int len = code;
        if (len > pcp) {
          throw new IllegalArgumentException("Corrupt LEAF payload length: " + len);
        }
        payloadStart = pcp - len;
        payloadLen = len;
        nodePostCodePos = -1;
        return;
      }

      if (kind == KIND_PREFIX) {
        if (sawPrefix) {
          throw new IllegalArgumentException("Chained PREFIX nodes are invalid at " + pcp);
        }
        sawPrefix = true;
        boolean hasDescent = (code & PREFIX_HAS_DESCENT_CONTENT) != 0;
        boolean hasAscent = (code & PREFIX_HAS_ASCENT_CONTENT) != 0;
        boolean hasChild = (code & PREFIX_HAS_CHILD) != 0;
        if (!hasDescent && !hasAscent) {
          throw new IllegalArgumentException(
              "Invalid PREFIX node without content: 0x" + Integer.toHexString(code));
        }
        int pos = pcp;
        if (hasDescent) {
          int vintLen = readReversedVIntLength(buf, pos);
          int len = readReversedVInt32(buf, pos, vintLen);
          pos = checkedSub(pos, vintLen, len);
          payloadStart = pos;
          payloadLen = len;
        }
        if (hasAscent) {
          int vintLen = readReversedVIntLength(buf, pos);
          int len = readReversedVInt32(buf, pos, vintLen);
          pos = checkedSub(pos, vintLen, len);
        }
        if (!hasChild) {
          nodePostCodePos = -1;
          return;
        }
        if (pos <= 0 || pos >= endPos) {
          throw new IllegalArgumentException("Corrupt PREFIX child pointer: " + pos);
        }
        endPos = pos;
        continue;
      }

      nodePostCodePos = pcp;
      nodeCode = code;
      if (kind == KIND_CHAIN) {
        int rem = (code & 63) + 1;
        if (rem > pcp) {
          throw new IllegalArgumentException("Truncated CHAIN node length: " + rem);
        }
        nodeNextIndex = rem;
      } else if (kind == KIND_SPARSE) {
        int count = ((code >> 2) & 0x1F) + 2;
        int bpp = (code & 3) + 1;
        if (count + (count - 1) * bpp > pcp) {
          throw new IllegalArgumentException("Truncated SPARSE node");
        }
        nodeExtra = count;
        nodeNextIndex = reverse ? (count - 1) : 0;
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
        nodeBitmapChildIdx = reverse ? (count - 1) : 0;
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

  private boolean advanceStep() {
    if (--remainingSteps < 0) {
      throw new IllegalArgumentException("Trie cursor exceeded linear step budget");
    }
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
      nodeBitmapChildIdx = stBitmapChildIdx[stackSize];
      if (descendFromCurrent()) {
        return true;
      }
    }
    exhausted = true;
    payloadStart = -1;
    payloadLen = 0;
    return false;
  }

  private boolean descendFromCurrent() {
    int pcp = nodePostCodePos;
    int code = nodeCode;
    int kind = KIND_TABLE[code >> 3];

    if (kind == KIND_CHAIN) {
      int rem = nodeNextIndex;
      if (rem <= 0 || rem > pcp) {
        throw new IllegalArgumentException("Corrupt CHAIN remaining length: " + rem);
      }
      ensurePathCapacity(pathLen + rem);
      for (int i = 0; i < rem; i++) {
        path[pathLen++] = buf[pcp - 1 - i];
      }
      loadNode(pcp - rem);
      return true;
    }

    if (kind == KIND_SPARSE) {
      int count = nodeExtra;
      int idx = nodeNextIndex;
      if (idx < 0 || idx >= count) {
        nodePostCodePos = -1;
        return false;
      }
      int nextIdx = reverse ? (idx - 1) : (idx + 1);
      if (nextIdx >= 0 && nextIdx < count) {
        pushBacktrack(pathLen, pcp, code, nextIdx, count, 0);
      }
      int transition = buf[pcp - 1 - idx] & 0xFF;
      ensurePathCapacity(pathLen + 1);
      path[pathLen++] = (byte) transition;

      int bpp = (code & 3) + 1;
      int base = pcp - (count + (count - 1) * bpp);
      long delta = idx == 0 ? 0L : readSizedInt(buf, pcp - count - (idx - 1) * bpp, bpp);
      loadNode(checkedTargetPos(base, delta, pcp + 1));
      return true;
    }

    if (kind == KIND_BITMAP) {
      int trans = nodeNextIndex;
      if (trans < 0 || trans > 255) {
        nodePostCodePos = -1;
        return false;
      }
      int count = nodeExtra;
      int childIdx = nodeBitmapChildIdx;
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

  private static int findChildInBranch(
      byte[] buf, int endPos, int pcp, int code, int kind, int targetByte) {
    if (kind == KIND_SPARSE) {
      int count = ((code >> 2) & 0x1F) + 2;
      int bpp = (code & 3) + 1;
      int base = pcp - (count + (count - 1) * bpp);
      if (base < 0) {
        throw new IllegalArgumentException("Truncated SPARSE node");
      }
      for (int i = 0; i < count; i++) {
        int t = buf[pcp - 1 - i] & 0xFF;
        if (t == targetByte) {
          long delta = i == 0 ? 0L : readSizedInt(buf, pcp - count - (i - 1) * bpp, bpp);
          return checkedTargetPos(base, delta, endPos);
        }
      }
      return -1;
    }
    if (kind == KIND_BITMAP) {
      if (pcp < 32) {
        throw new IllegalArgumentException("Truncated BITMAP node");
      }
      int byteIdx = targetByte >> 3;
      int bitMask = 1 << (targetByte & 7);
      int bmByte = buf[pcp - 1 - byteIdx] & 0xFF;
      if ((bmByte & bitMask) == 0) {
        return -1;
      }
      int count = bitmapCardinality(buf, pcp);
      int bpp = (code & 7) + 1;
      if (count <= 0 || 32L + (long) (count - 1) * bpp > pcp) {
        throw new IllegalArgumentException("Truncated BITMAP pointer table");
      }
      int childIdx = bitmapCardinalityUpTo(buf, pcp, targetByte);
      int base = pcp - 32 - (count - 1) * bpp;
      long delta = childIdx == 0 ? 0L : readSizedInt(buf, pcp - 32 - (childIdx - 1) * bpp, bpp);
      return checkedTargetPos(base, delta, endPos);
    }
    if (kind == KIND_DENSE) {
      int bpp = (code & 7) + 1;
      int base = pcp - 256 * bpp;
      if (base < 0) {
        throw new IllegalArgumentException("Truncated DENSE node");
      }
      long notPresent = bpp == 8 ? -1L : (1L << (bpp * 8)) - 1L;
      long delta = readSizedInt(buf, pcp - targetByte * bpp, bpp);
      if (delta == notPresent) {
        return -1;
      }
      return checkedTargetPos(base, delta, endPos);
    }
    return -1;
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

  private static int bitmapCardinalityUpTo(byte[] buf, int pcp, int upToTransition) {
    int bits = 0;
    int fullBytes = upToTransition >> 3;
    for (int i = 0; i < fullBytes; i++) {
      bits += Integer.bitCount(buf[pcp - 1 - i] & 0xFF);
    }
    int rem = upToTransition & 7;
    if (rem > 0) {
      bits += Integer.bitCount((buf[pcp - 1 - fullBytes] & 0xFF) & ((1 << rem) - 1));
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
