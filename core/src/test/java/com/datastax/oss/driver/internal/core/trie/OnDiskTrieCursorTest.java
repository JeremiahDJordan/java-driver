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

import com.datastax.oss.protocol.internal.util.Bytes;
import java.io.ByteArrayOutputStream;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Random;
import org.junit.Test;

/** Reads each kind of node from bytes put together by hand. */
public class OnDiskTrieCursorTest {

  /** A range of codes of leaves with a path. The last code has the length of the path in a byte. */
  private static final class PathLeaves {
    final int firstCode;
    final int lastCode;
    final String omittedSuffix;
    final boolean omitsHeader;
    final boolean hasPayloadLength;

    PathLeaves(
        int firstCode,
        int lastCode,
        String omittedSuffix,
        boolean omitsHeader,
        boolean hasPayloadLength) {
      this.firstCode = firstCode;
      this.lastCode = lastCode;
      this.omittedSuffix = omittedSuffix;
      this.omitsHeader = omitsHeader;
      this.hasPayloadLength = hasPayloadLength;
    }
  }

  private static final PathLeaves[] PATH_LEAVES = {
    new PathLeaves(0x20, 0x23, "", false, true),
    new PathLeaves(0x24, 0x29, "38", false, true),
    new PathLeaves(0x2A, 0x31, "0038", false, true),
    new PathLeaves(0x32, 0x35, "", true, true),
    new PathLeaves(0x36, 0x43, "38", true, true),
    new PathLeaves(0x44, 0x53, "0038", true, true),
    new PathLeaves(0x54, 0x5F, "38", true, false),
    new PathLeaves(0x60, 0x6F, "0038", true, false),
  };

  @Test
  public void should_read_leaves_without_path() {
    for (int length = 1; length <= 15; length++) {
      byte[] payload = sequence(0x41, length);
      assertEntries(concat(payload, bytes(length)), "=" + hex(payload));
    }
    for (int length = 0; length <= 15; length++) {
      byte[] payload = sequence(0x41, length);
      assertEntries(concat(payload, bytes(0x10 + length)), "=48" + hex(payload));
    }
  }

  @Test
  public void should_read_leaves_with_path() {
    int code = 0x20;
    for (PathLeaves leaves : PATH_LEAVES) {
      assertThat(leaves.firstCode).isEqualTo(code);
      for (; code <= leaves.lastCode; code++) {
        int lengthInCode = code - leaves.firstCode;
        int[] lengths =
            code < leaves.lastCode ? new int[] {lengthInCode} : new int[] {0, lengthInCode, 255};
        for (int length : lengths) {
          byte[] path = sequence(0x61, length);
          byte[] end = concat(path, code < leaves.lastCode ? bytes(code) : bytes(length, code));
          String key = hex(path) + leaves.omittedSuffix;
          if (!leaves.hasPayloadLength) {
            assertEntries(end, key + "=48");
            continue;
          }
          for (int payloadLength : new int[] {1, 5, 300}) {
            byte[] payload = sequence(0x41, payloadLength);
            // 300 is 81 2C as a vint
            byte[] vint = payloadLength == 300 ? bytes(0x2C, 0x81) : bytes(payloadLength);
            assertEntries(
                concat(payload, vint, end),
                key + "=" + (leaves.omitsHeader ? "48" : "") + hex(payload));
          }
        }
      }
    }
    assertThat(code).isEqualTo(0x70);
    // a cell of a map<text, text>
    assertEntries(
        Bytes.getArray(Bytes.fromHexString("0x626C7565046C6F7247")), "6c6f720038=48626c7565");
  }

  @Test
  public void should_read_chains() {
    for (int length : new int[] {1, 2, 15, 16, 17, 256}) {
      byte[] transitions = sequence(0x10, length);
      byte[] end = length < 16 ? bytes(0x6F + length) : bytes(length - 1, 0x7F);
      assertEntries(concat(bytes(0x08, 0x01), transitions, end), hex(transitions) + "=08");
    }
    // two chains, the deepest first, and a leaf with the end of the path
    assertEntries(
        bytes(0x08, 0x01, 0x05, 0x06, 0x22, 0x03, 0x04, 0x71, 0x02, 0x70), "0203040506=08");
  }

  @Test
  public void should_read_sparse_nodes_in_both_directions() {
    for (int code = 0x80; code < 0xC4; code++) {
      boolean isWide = code >= 0xC0;
      int distanceBytes = isWide ? (code & 1) + 3 : (code >> 4 & 1) + 1;
      boolean isLastNear = (code & (isWide ? 0x02 : 0x20)) != 0;
      boolean hasCountByte = isWide || (code & 0x0F) == 0x0F;
      int[] counts = hasCountByte ? new int[] {2, 17, 32} : new int[] {(code & 0x0F) + 2};
      for (int count : counts) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        int[] ends = new int[count];
        List<String> expected = new ArrayList<>();
        for (int i = 0; i < count; i++) {
          int child = isLastNear ? i : count - 1 - i;
          byte[] payload = sequence(0x41, child % 7 + 1);
          write(out, payload);
          out.write(payload.length);
          ends[child] = out.size();
          expected.add(isLastNear ? i : 0, String.format("%02x=%s", child * 3, hex(payload)));
        }
        for (int i = count - 1; i > 0; i--) {
          int distance = Math.abs(ends[i] - ends[i - 1]);
          for (int b = 0; b < distanceBytes; b++) {
            out.write(b == 0 ? distance : 0);
          }
        }
        for (int i = count - 1; i >= 0; i--) {
          out.write(i * 3);
        }
        if (hasCountByte) {
          out.write(count - 2);
        }
        out.write(code);
        assertEntries(out.toByteArray(), expected.toArray(new String[0]));
      }
    }
  }

  @Test
  public void should_read_sparse_distances_of_all_sizes() {
    for (int distanceBytes = 2; distanceBytes <= 4; distanceBytes++) {
      int length = distanceBytes == 2 ? 0x1234 : 0x012345;
      byte[] large = sequence(0x41, length);
      ByteArrayOutputStream vint = new ByteArrayOutputStream();
      OnDiskTrieImmediateWriter.writeReversedUnsignedVInt(length, vint);
      byte[] largeLeaf = concat(large, vint.toByteArray(), bytes(0x20));
      byte[] smallLeaf = bytes(0x08, 0x01);
      for (boolean isLastNear : new boolean[] {true, false}) {
        // the child that is written last is after the other two
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        write(out, concat(smallLeaf, largeLeaf, smallLeaf));
        int[] distances =
            isLastNear
                ? new int[] {smallLeaf.length, largeLeaf.length}
                : new int[] {largeLeaf.length, smallLeaf.length};
        for (int distance : distances) {
          for (int b = 0; b < distanceBytes; b++) {
            out.write(distance >>> 8 * b);
          }
        }
        write(out, bytes(3, 2, 1));
        if (distanceBytes == 2) {
          out.write(0x80 | (isLastNear ? 0x20 : 0) | 0x10 | 1);
        } else {
          out.write(1);
          out.write(0xC0 | (isLastNear ? 0x02 : 0) | (distanceBytes - 3));
        }
        assertEntries(out.toByteArray(), "01=08", "02=" + hex(large), "03=08");
      }
    }
  }

  @Test
  public void should_read_dense_nodes_and_relays() {
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    write(out, bytes(0x21, 0x01, 0x22, 0x01, 0x23, 0x01));
    // the children 00, 80 and FF, of which 80 is the last one written, and FF is a relay to the
    // first
    write(out, bytes(0x04, 0xF8));
    int[] ends = new int[256];
    ends[0x00] = 4;
    ends[0x80] = 6;
    ends[0xFF] = 8;
    for (int i = 255; i >= 0; i--) {
      out.write(ends[i] == 0 ? 0xFF : 8 - ends[i]);
    }
    out.write(0xE8);
    assertEntries(out.toByteArray(), "00=22", "80=23", "ff=21");
  }

  @Test
  public void should_read_content_of_nodes_with_children() {
    // 06 at the root, 08 at 40, whose children are two cells, and a row without cells at 41
    assertEntries(
        bytes(
            0x01, 0x11, 0x02, 0x03, 0x12, 0x03, 0x01, 0x00, 0xA0, 0x08, 0x01, 0xF5, 0x08, 0x01,
            0x02, 0x41, 0x40, 0xA0, 0x06, 0x01, 0xF5),
        "=06",
        "40=08",
        "4000=4801",
        "4001=480203",
        "41=08");
  }

  @Test
  public void should_reject_unused_codes() {
    for (int code = 0xC4; code < 0xE0; code++) {
      byte[] root = concat(new byte[64], bytes(code));
      assertThatThrownBy(() -> entries(root, false))
          .isInstanceOf(IllegalArgumentException.class)
          .hasMessageContaining("Unknown trie node 0x" + Integer.toHexString(code));
      byte[] child = concat(root, bytes(0x01, 0x70));
      assertThatThrownBy(() -> entries(child, false))
          .isInstanceOf(IllegalArgumentException.class)
          .hasMessageContaining("Unknown trie node 0x" + Integer.toHexString(code));
    }
  }

  @Test
  public void should_reject_malformed_nodes() {
    for (byte[] trie :
        new byte[][] {
          bytes(0x00), // no payload
          bytes(0x00, 0x20), // the same with a path
          bytes(0x08, 0x02), // truncated payload
          bytes(0x02, 0x20),
          bytes(0x01, 0x45), // no length of the payload
          bytes(0x05, 0x23), // truncated path
          bytes(0x23), // no length of the path
          bytes(0x01, 0x70), // no child of a chain
          bytes(0x7F),
          bytes(0x01, 0x02, 0xA0), // truncated sparse node
          bytes(0x01, 0x02, 0x01, 0xA0), // no child of a sparse node
          bytes(0x08, 0x01, 0x03, 0x02, 0x01, 0xA0), // the first child ends before the trie
          bytes(0x08, 0x01, 0x03, 0x02, 0x01, 0x80),
          bytes(0xC0),
          bytes(0x08, 0x01, 0x06, 0x01, 0xF5), // a leaf below the content of a node
          // a cell below packed cells
          bytes(0x48, 0x01, 0x40, 0x70, 0xC0, 0x02, 0x01, 0x61, 0x00, 0x05, 0xF5),
          bytes(0x06, 0x01, 0xF0), // no content
          bytes(0x06, 0x01, 0xF1),
          bytes(0x06, 0x01, 0xF2), // content after the branch
          bytes(0x08, 0x01, 0x40, 0x70, 0x06, 0x01, 0xF3),
          bytes(0x06, 0x01, 0x06, 0x01, 0xF6),
          bytes(0x08, 0x01, 0x40, 0x70, 0x06, 0x01, 0x06, 0x01, 0xF7),
        }) {
      assertThatThrownBy(() -> entries(trie, false))
          .as(hex(trie))
          .isInstanceOf(IllegalArgumentException.class);
    }
  }

  @Test
  public void should_end_or_reject_random_bytes() {
    Random random = new Random(57);
    for (int i = 0; i < 50_000; i++) {
      byte[] trie = new byte[1 + random.nextInt(80)];
      random.nextBytes(trie);
      OnDiskTrieCursor cursor;
      try {
        cursor = new OnDiskTrieCursor(trie, trie.length, random.nextBoolean());
        while (cursor.nextPayload()) {
          assertThat(cursor.payloadStart()).isNotNegative();
          assertThat(cursor.payloadStart() + cursor.payloadLength())
              .isLessThanOrEqualTo(trie.length);
        }
      } catch (IllegalArgumentException expected) {
        // malformed
      }
    }
  }

  /** Checks the paths and payloads in {@code trie}, as {@code path=payload}, in both directions. */
  private static void assertEntries(byte[] trie, String... expected) {
    assertThat(entries(trie, false)).containsExactly(expected);
    List<String> reversed = new ArrayList<>();
    for (String entry : expected) {
      // content comes before what is below it in both directions
      int at = 0;
      String path = entry.substring(0, entry.indexOf('='));
      while (at < reversed.size()
          && path.startsWith(reversed.get(at).substring(0, reversed.get(at).indexOf('=')))) {
        at++;
      }
      reversed.add(at, entry);
    }
    assertThat(entries(trie, true)).isEqualTo(reversed);
  }

  private static List<String> entries(byte[] trie, boolean reverse) {
    OnDiskTrieCursor cursor = new OnDiskTrieCursor(trie, trie.length, reverse);
    List<String> entries = new ArrayList<>();
    while (cursor.nextPayload()) {
      int start = cursor.payloadStart();
      entries.add(
          hex(Arrays.copyOf(cursor.pathBytes(), cursor.pathLength()))
              + String.format("=%02x", cursor.payloadHeader())
              + hex(Arrays.copyOfRange(trie, start, start + cursor.payloadLength())));
    }
    return entries;
  }

  private static byte[] sequence(int first, int length) {
    byte[] bytes = new byte[length];
    for (int i = 0; i < length; i++) {
      bytes[i] = (byte) (first + i % 0x17);
    }
    return bytes;
  }

  private static String hex(byte[] bytes) {
    return Bytes.toHexString(bytes).substring(2);
  }

  private static byte[] bytes(int... values) {
    byte[] bytes = new byte[values.length];
    for (int i = 0; i < values.length; i++) {
      bytes[i] = (byte) values[i];
    }
    return bytes;
  }

  private static void write(ByteArrayOutputStream out, byte[] bytes) {
    out.write(bytes, 0, bytes.length);
  }

  private static byte[] concat(byte[]... parts) {
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    for (byte[] part : parts) {
      write(out, part);
    }
    return out.toByteArray();
  }
}
