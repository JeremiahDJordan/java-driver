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

/**
 * Strictly iterative post-order immediate writer producing Cassandra-exact {@code
 * OnDiskDeletionAwareTrie} byte arrays (with optional root-only deletion branch in {@code RANGE}
 * style).
 */
public final class OnDiskTrieImmediateWriter {

  private static final int CHAIN_BITS = 0x40;
  private static final int SPARSE_BITS = 0x80;
  private static final int BITMAP_BITS = 0xE0;
  private static final int PREFIX_BITS = 0xF0;
  private static final int RELAY_BITS = 0xF8;

  private static final int PREFIX_HAS_CHILD = 0x01;
  private static final int PREFIX_HAS_ASCENT = 0x02;
  private static final int PREFIX_HAS_DESCENT = 0x04;

  private static final int MAX_LEAF_LEN = 63;
  private static final int MAX_CHAIN_LEN = 64;
  private static final int MAX_SPARSE_COUNT = 25;

  public static final class Entry {
    public final byte[] key;
    public final byte[] descentPayload;
    public final byte[] ascentPayload; // only used for RANGE deletion branches

    public Entry(byte[] key, byte[] descentPayload) {
      this(key, descentPayload, null);
    }

    public Entry(byte[] key, byte[] descentPayload, byte[] ascentPayload) {
      this.key = key;
      this.descentPayload = descentPayload;
      this.ascentPayload = ascentPayload;
    }
  }

  private static final class Node {
    byte[] descentPayload;
    byte[] ascentPayload;
    final List<Edge> edges = new ArrayList<>(2);

    /** Maintains ascending transition order on insert so no recursive sort pass is needed. */
    Node getOrCreateChild(int b) {
      int lo = 0;
      int hi = edges.size() - 1;
      while (lo <= hi) {
        int mid = (lo + hi) >>> 1;
        int t = edges.get(mid).transition;
        if (t == b) {
          return edges.get(mid).child;
        }
        if (t < b) {
          lo = mid + 1;
        } else {
          hi = mid - 1;
        }
      }
      Node child = new Node();
      edges.add(lo, new Edge(b, child));
      return child;
    }
  }

  private static final class Edge {
    final int transition;
    final Node child;

    Edge(int transition, Node child) {
      this.transition = transition;
      this.child = child;
    }
  }

  private static final class Frame {
    final Node node;
    final int rootAlternateBranchPos;
    boolean isChain;
    byte[] chainBytes;
    int chainLen;
    int nextChildIdx;
    int[] childEndPos;
    int parentSlot; // -1 for root, else index in parent's childEndPos (or 0 for chain)

    Frame(Node node, int rootAlternateBranchPos, int parentSlot) {
      this.node = node;
      this.rootAlternateBranchPos = rootAlternateBranchPos;
      this.parentSlot = parentSlot;
    }
  }

  private OnDiskTrieImmediateWriter() {}

  /**
   * Writes a Cassandra {@code OnDiskDeletionAwareTrie} from live entries and optional
   * deletion-branch entries (which are written as a root-only {@code RANGE} alternate branch).
   */
  public static byte[] writeDeletionAware(List<Entry> liveEntries, List<Entry> deletionEntries) {
    ByteArrayOutputStream out = new ByteArrayOutputStream(256);

    int delBranchRoot = -1;
    if (deletionEntries != null && !deletionEntries.isEmpty()) {
      Node delRoot = buildTree(deletionEntries);
      delBranchRoot = writeTreeIterative(delRoot, out, -1);
    }

    Node liveRoot = buildTree(liveEntries);
    writeTreeIterative(liveRoot, out, delBranchRoot);
    return out.toByteArray();
  }

  private static Node buildTree(List<Entry> entries) {
    Node root = new Node();
    for (int i = 0; i < entries.size(); i++) {
      Entry e = entries.get(i);
      Node cur = root;
      for (int j = 0; j < e.key.length; j++) {
        cur = cur.getOrCreateChild(e.key[j] & 0xFF);
      }
      if (e.descentPayload != null) {
        cur.descentPayload = e.descentPayload;
      }
      if (e.ascentPayload != null) {
        cur.ascentPayload = e.ascentPayload;
      }
    }
    return root;
  }

  private static int writeTreeIterative(
      Node root, ByteArrayOutputStream out, int rootAlternateBranchPos) {
    List<Frame> stack = new ArrayList<>(32);
    Frame rootFrame = new Frame(root, rootAlternateBranchPos, -1);
    initFrame(rootFrame);
    stack.add(rootFrame);
    int rootEndPos = -1;

    while (!stack.isEmpty()) {
      Frame f = stack.get(stack.size() - 1);
      if (f.isChain) {
        if (f.nextChildIdx == 0) {
          f.nextChildIdx = 1;
          Node target = followChain(f.node, f.chainLen);
          Frame childFrame = new Frame(target, -1, 0);
          initFrame(childFrame);
          stack.add(childFrame);
          continue;
        }
      } else if (f.childEndPos != null && f.nextChildIdx >= 0) {
        // Write children in reverse order so child[0] ends immediately before the branch node
        // (matching Cassandra's implicit-0 delta for child index 0).
        int idx = f.nextChildIdx--;
        Frame childFrame = new Frame(f.node.edges.get(idx).child, -1, idx);
        initFrame(childFrame);
        stack.add(childFrame);
        continue;
      }

      // All children of f have been emitted; serialize f now.
      int endPos = emitNode(f, out);
      stack.remove(stack.size() - 1);
      if (stack.isEmpty()) {
        rootEndPos = endPos;
      } else {
        Frame parent = stack.get(stack.size() - 1);
        parent.childEndPos[f.parentSlot] = endPos;
      }
    }
    return rootEndPos;
  }

  private static void initFrame(Frame f) {
    int edgeCount = f.node.edges.size();
    if (edgeCount == 0) {
      f.isChain = false;
      f.childEndPos = null;
      f.nextChildIdx = -1;
    } else if (edgeCount == 1) {
      // Compress consecutive single-edge, no-content nodes into a CHAIN (up to 64 bytes).
      byte[] chainBytes = new byte[MAX_CHAIN_LEN];
      int chainLen = 0;
      Node cur = f.node;
      while (cur.edges.size() == 1 && chainLen < MAX_CHAIN_LEN) {
        Edge e = cur.edges.get(0);
        chainBytes[chainLen++] = (byte) e.transition;
        cur = e.child;
        if (cur.descentPayload != null || cur.ascentPayload != null) {
          break;
        }
      }
      f.isChain = true;
      f.chainBytes = chainBytes;
      f.chainLen = chainLen;
      f.childEndPos = new int[1];
      f.nextChildIdx = 0;
    } else {
      f.isChain = false;
      f.childEndPos = new int[edgeCount];
      f.nextChildIdx = edgeCount - 1;
    }
  }

  private static Node followChain(Node start, int steps) {
    Node cur = start;
    for (int i = 0; i < steps; i++) {
      cur = cur.edges.get(0).child;
    }
    return cur;
  }

  private static int emitNode(Frame f, ByteArrayOutputStream out) {
    Node node = f.node;
    int childrenEndPos = -1;
    boolean hasChildren = !node.edges.isEmpty();

    if (hasChildren) {
      if (f.isChain) {
        int childEnd = f.childEndPos[0];
        int curPos = out.size();
        if (childEnd != curPos) {
          writeRelay(curPos - childEnd, out);
        }
        // Write chain bytes in reverse so buf[postCodePos - 1] is chainBytes[0].
        for (int i = f.chainLen - 1; i >= 0; i--) {
          out.write(f.chainBytes[i] & 0xFF);
        }
        out.write(CHAIN_BITS | (f.chainLen - 1));
        childrenEndPos = out.size();
      } else {
        int count = node.edges.size();
        int[] childEndPos = f.childEndPos;
        int basePos = out.size();
        long maxDelta = 0L;
        for (int i = 1; i < count; i++) {
          long d = basePos - childEndPos[i];
          if (d > maxDelta) {
            maxDelta = d;
          }
        }
        int bpp = bytesNeeded(maxDelta);

        if (childEndPos[0] != basePos) {
          writeRelay(basePos - childEndPos[0], out);
          basePos = out.size();
          maxDelta = 0L;
          for (int i = 1; i < count; i++) {
            long d = basePos - childEndPos[i];
            if (d > maxDelta) {
              maxDelta = d;
            }
          }
          bpp = bytesNeeded(maxDelta);
        }

        if (count <= MAX_SPARSE_COUNT && bpp <= 4) {
          for (int i = count - 1; i >= 1; i--) {
            writeReversedSizedInt(basePos - childEndPos[i], bpp, out);
          }
          for (int i = count - 1; i >= 0; i--) {
            out.write(node.edges.get(i).transition);
          }
          out.write(SPARSE_BITS | ((count - 2) << 2) | (bpp - 1));
        } else {
          for (int i = count - 1; i >= 1; i--) {
            writeReversedSizedInt(basePos - childEndPos[i], bpp, out);
          }
          byte[] bitmap = new byte[32];
          for (int i = 0; i < count; i++) {
            int t = node.edges.get(i).transition;
            bitmap[t >> 3] |= (byte) (1 << (t & 7));
          }
          for (int i = 31; i >= 0; i--) {
            out.write(bitmap[i] & 0xFF);
          }
          out.write(BITMAP_BITS | (bpp - 1));
        }
        childrenEndPos = out.size();
      }
    }

    boolean hasDescent = node.descentPayload != null;
    boolean hasAscent = node.ascentPayload != null || f.rootAlternateBranchPos > 0;

    if (!hasDescent && !hasAscent) {
      return childrenEndPos;
    }

    if (!hasChildren && hasDescent && !hasAscent && node.descentPayload.length <= MAX_LEAF_LEN) {
      out.write(node.descentPayload, 0, node.descentPayload.length);
      out.write(node.descentPayload.length);
      return out.size();
    }

    // PREFIX node layout: children, then ascent slot, then descent slot, then PREFIX code byte.
    if (f.rootAlternateBranchPos > 0) {
      int slotStart = out.size();
      long delta = slotStart - f.rootAlternateBranchPos;
      if (delta == 0L) {
        out.write(0);
      } else {
        int bpp = bytesNeeded(delta);
        writeReversedSizedInt(delta, bpp, out);
        VIntCoding.writeReversedUnsignedVInt(bpp, out);
      }
    } else if (node.ascentPayload != null) {
      out.write(node.ascentPayload, 0, node.ascentPayload.length);
      VIntCoding.writeReversedUnsignedVInt(node.ascentPayload.length, out);
    }

    if (hasDescent) {
      out.write(node.descentPayload, 0, node.descentPayload.length);
      VIntCoding.writeReversedUnsignedVInt(node.descentPayload.length, out);
    }

    int prefixCode =
        PREFIX_BITS
            | (hasChildren ? PREFIX_HAS_CHILD : 0)
            | (hasAscent ? PREFIX_HAS_ASCENT : 0)
            | (hasDescent ? PREFIX_HAS_DESCENT : 0);
    out.write(prefixCode);
    return out.size();
  }

  private static void writeRelay(long delta, ByteArrayOutputStream out) {
    int bpp = bytesNeeded(delta);
    writeReversedSizedInt(delta, bpp, out);
    out.write(RELAY_BITS | (bpp - 1));
  }

  private static int bytesNeeded(long value) {
    if (value <= 0xFFL) return 1;
    if (value <= 0xFFFFL) return 2;
    if (value <= 0xFFFFFFL) return 3;
    if (value <= 0xFFFFFFFFL) return 4;
    if (value <= 0xFFFFFFFFFFL) return 5;
    if (value <= 0xFFFFFFFFFFFFL) return 6;
    if (value <= 0xFFFFFFFFFFFFFFL) return 7;
    return 8;
  }

  private static void writeReversedSizedInt(long value, int bytes, ByteArrayOutputStream out) {
    for (int i = 0; i < bytes; i++) {
      out.write((int) ((value >>> (i * 8)) & 0xFFL));
    }
  }
}
