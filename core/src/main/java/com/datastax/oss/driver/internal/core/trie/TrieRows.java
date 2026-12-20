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

import com.datastax.oss.driver.api.core.cql.ColumnDefinition;
import com.datastax.oss.driver.api.core.cql.ColumnDefinitions;
import com.datastax.oss.driver.api.core.cql.Row;
import com.datastax.oss.driver.api.core.type.UserDefinedType;
import com.datastax.oss.driver.internal.core.context.InternalDriverContext;
import com.datastax.oss.driver.internal.core.cql.DefaultRow;
import com.datastax.oss.driver.internal.core.util.CountingIterator;
import com.datastax.oss.protocol.internal.Message;
import com.datastax.oss.protocol.internal.PrimitiveCodec;
import com.datastax.oss.protocol.internal.ProtocolConstants;
import com.datastax.oss.protocol.internal.response.Result;
import com.datastax.oss.protocol.internal.response.result.RawType;
import com.datastax.oss.protocol.internal.response.result.RowsMetadata;
import io.netty.buffer.ByteBuf;
import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Native-protocol {@code RESULT} message of kind {@code TRIE_ROWS (0x40)}, carrying one or more
 * canonical live trie segments directly without coordinator row reserialization.
 *
 * <p>The {@link TrieLayoutDescriptor} follows the result metadata unless the metadata has {@code
 * NO_METADATA} set; {@link #layout} is then null and the caller supplies the layout cached for the
 * request's {@code result_metadata_id}.
 */
public final class TrieRows extends Result {

  public static final int KIND_TRIE_ROWS = 0x40;

  public static final byte SEGMENT_FLAG_SINGLE_PARTITION = 1 << 0;
  public static final byte SEGMENT_FLAG_REVERSED = 1 << 1;
  public static final byte SEGMENT_FLAG_HAS_STATIC_ROW = 1 << 2;

  /**
   * The segment's rows are emitted in the order given by {@link Segment#rowOrder}, an index
   * permutation over the rows decoded in trie order. Only valid on a single-segment response.
   */
  public static final byte SEGMENT_FLAG_HAS_ROW_ORDER = 1 << 3;

  /**
   * The segment carries explicit {@code trieColId -> resultSlot} maps; without it, static and
   * regular trie column {@code j} feeds the {@code j}-th static or regular projection slot.
   */
  public static final byte SEGMENT_FLAG_HAS_COLUMN_REMAP = 1 << 4;

  private static final int KNOWN_SEGMENT_FLAGS = 0x1F;

  private static final int[] NO_IDS = new int[0];

  private static final int TYPE_LIVENESS = 4;
  private static final int TYPE_COMPLEX_MARKER = 5;
  private static final int TYPE_PARTITION_MARKER = 6;
  private static final int TYPE_EMPTY_LIVENESS = 8;
  private static final int TYPE_CELL = 9;
  private static final int TYPE_PARTITION_DATA = 10;

  private static final int CELL_IS_DELETED = 0x01;
  private static final int CELL_IS_EXPIRING = 0x02;

  public static final class Segment {
    public final byte segmentFlags;
    public final int segmentRowCount;
    public final ByteBuffer singlePartitionKey;
    // Explicit column maps, empty without SEGMENT_FLAG_HAS_COLUMN_REMAP.
    public final int[] staticTrieColIds;
    public final int[] staticResultSlots;
    public final int[] regularTrieColIds;
    public final int[] regularResultSlots;
    public final byte[] liveTrieBytes;
    /** Emission order of the rows decoded in trie order, or null without {@code HAS_ROW_ORDER}. */
    public final int[] rowOrder;

    /** Builds a segment using identity column mapping. */
    public Segment(
        byte segmentFlags,
        int segmentRowCount,
        ByteBuffer singlePartitionKey,
        byte[] liveTrieBytes,
        int[] rowOrder) {
      this(
          segmentFlags,
          segmentRowCount,
          singlePartitionKey,
          NO_IDS,
          NO_IDS,
          NO_IDS,
          NO_IDS,
          liveTrieBytes,
          rowOrder);
    }

    public Segment(
        byte segmentFlags,
        int segmentRowCount,
        ByteBuffer singlePartitionKey,
        int[] staticTrieColIds,
        int[] staticResultSlots,
        int[] regularTrieColIds,
        int[] regularResultSlots,
        byte[] liveTrieBytes,
        int[] rowOrder) {
      if ((segmentFlags & ~KNOWN_SEGMENT_FLAGS) != 0) {
        throw new IllegalArgumentException(
            "Unknown TRIE_ROWS segment flags: 0x" + Integer.toHexString(segmentFlags & 0xFF));
      }
      if ((segmentFlags & SEGMENT_FLAG_HAS_ROW_ORDER) != 0) {
        if (rowOrder == null) {
          throw new IllegalArgumentException("Missing rowOrder for HAS_ROW_ORDER segment");
        }
        validateRowOrder(rowOrder, segmentRowCount);
      } else if (rowOrder != null) {
        throw new IllegalArgumentException("rowOrder given without HAS_ROW_ORDER flag");
      }
      if (staticTrieColIds.length != staticResultSlots.length
          || regularTrieColIds.length != regularResultSlots.length) {
        throw new IllegalArgumentException("Mismatched TRIE_ROWS column map lengths");
      }
      if ((segmentFlags & SEGMENT_FLAG_HAS_COLUMN_REMAP) == 0
          && (staticTrieColIds.length > 0 || regularTrieColIds.length > 0)) {
        throw new IllegalArgumentException("Column maps given without HAS_COLUMN_REMAP flag");
      }
      this.segmentFlags = segmentFlags;
      this.segmentRowCount = segmentRowCount;
      this.singlePartitionKey = singlePartitionKey;
      this.staticTrieColIds = staticTrieColIds;
      this.staticResultSlots = staticResultSlots;
      this.regularTrieColIds = regularTrieColIds;
      this.regularResultSlots = regularResultSlots;
      this.liveTrieBytes = liveTrieBytes;
      this.rowOrder = rowOrder;
    }

    public boolean isSinglePartition() {
      return (segmentFlags & SEGMENT_FLAG_SINGLE_PARTITION) != 0;
    }

    public boolean isReversed() {
      return (segmentFlags & SEGMENT_FLAG_REVERSED) != 0;
    }

    public boolean hasStaticRow() {
      return (segmentFlags & SEGMENT_FLAG_HAS_STATIC_ROW) != 0;
    }

    public boolean hasRowOrder() {
      return (segmentFlags & SEGMENT_FLAG_HAS_ROW_ORDER) != 0;
    }

    public boolean hasColumnRemap() {
      return (segmentFlags & SEGMENT_FLAG_HAS_COLUMN_REMAP) != 0;
    }

    private static void validateRowOrder(int[] rowOrder, int segmentRowCount) {
      if (rowOrder.length != segmentRowCount) {
        throw new IllegalArgumentException(
            "rowOrder length " + rowOrder.length + " != segmentRowCount " + segmentRowCount);
      }
      boolean[] seen = new boolean[segmentRowCount];
      for (int i = 0; i < rowOrder.length; i++) {
        int idx = rowOrder[i];
        if (idx < 0 || idx >= segmentRowCount) {
          throw new IllegalArgumentException(
              "Out-of-range rowOrder index " + idx + " for segmentRowCount " + segmentRowCount);
        }
        if (seen[idx]) {
          throw new IllegalArgumentException("Duplicate rowOrder index " + idx);
        }
        seen[idx] = true;
      }
    }
  }

  public final RowsMetadata metadata;
  /** Null iff {@link #metadata} has {@code NO_METADATA} set. */
  public final TrieLayoutDescriptor layout;

  public final List<Segment> segments;

  public TrieRows(RowsMetadata metadata, TrieLayoutDescriptor layout, List<Segment> segments) {
    super(KIND_TRIE_ROWS);
    if (hasNoMetadata(metadata) != (layout == null)) {
      throw new IllegalArgumentException(
          "TRIE_ROWS layout must be omitted exactly when NO_METADATA is set");
    }
    this.metadata = metadata;
    this.layout = layout;
    this.segments = Collections.unmodifiableList(new ArrayList<>(segments));
    if (this.segments.size() != 1 && hasRowOrder()) {
      throw new IllegalArgumentException(
          "HAS_ROW_ORDER requires a single-segment TRIE_ROWS, got " + this.segments.size());
    }
  }

  private static boolean hasNoMetadata(RowsMetadata metadata) {
    return (metadata.flags & ProtocolConstants.RowsFlag.NO_METADATA) != 0;
  }

  /** Whether any segment carries {@link #SEGMENT_FLAG_HAS_ROW_ORDER}. */
  public boolean hasRowOrder() {
    for (int i = 0; i < segments.size(); i++) {
      if (segments.get(i).hasRowOrder()) {
        return true;
      }
    }
    return false;
  }

  public RowsMetadata getMetadata() {
    return metadata;
  }

  public int totalRowCount() {
    int total = 0;
    for (int i = 0; i < segments.size(); i++) {
      total = Math.addExact(total, segments.get(i).segmentRowCount);
    }
    return total;
  }

  /**
   * Returns a lazy {@link CountingIterator} yielding immutable {@link DefaultRow} instances backed
   * by zero-copy {@link ByteBuffer#wrap(byte[], int, int)} slices into each segment's owned {@code
   * liveTrieBytes}.
   *
   * @param layout the layout of this response: {@link #layout}, or the cached one if it is null.
   */
  public CountingIterator<Row> rowIterator(
      TrieLayoutDescriptor layout, ColumnDefinitions definitions, InternalDriverContext context) {
    if (layout.projectionSlots.size() != definitions.size()) {
      throw new IllegalArgumentException(
          "TRIE_ROWS layout has "
              + layout.projectionSlots.size()
              + " projection slots for "
              + definitions.size()
              + " result columns");
    }
    return new TrieRowIterator(this, layout, definitions, context);
  }

  @Override
  public String toString() {
    return "TRIE_ROWS(" + totalRowCount() + " rows, " + segments.size() + " segments)";
  }

  public static final class SubCodec extends Result.SubCodec {
    public SubCodec(int protocolVersion) {
      super(KIND_TRIE_ROWS, protocolVersion);
    }

    @Override
    public <B> void encode(B dest, Message message, PrimitiveCodec<B> encoder) {
      TrieRows msg = (TrieRows) message;
      msg.metadata.encode(dest, encoder, false, protocolVersion);
      if (msg.layout != null) {
        msg.layout.encode(dest, encoder, protocolVersion);
      }
      VIntCoding.writeUnsignedVInt32(msg.segments.size(), dest, encoder);
      for (int i = 0; i < msg.segments.size(); i++) {
        Segment seg = msg.segments.get(i);
        encoder.writeByte(seg.segmentFlags, dest);
        VIntCoding.writeUnsignedVInt32(seg.segmentRowCount, dest, encoder);
        if (seg.isSinglePartition()) {
          int pkLen = seg.singlePartitionKey == null ? 0 : seg.singlePartitionKey.remaining();
          VIntCoding.writeUnsignedVInt32(pkLen, dest, encoder);
          if (pkLen > 0) {
            ByteBuffer dup = seg.singlePartitionKey.duplicate();
            if (dest instanceof ByteBuf) {
              ((ByteBuf) dest).writeBytes(dup);
            } else {
              for (int k = 0; k < pkLen; k++) {
                encoder.writeByte(dup.get(), dest);
              }
            }
          }
        }
        if (seg.hasColumnRemap()) {
          writeColumnMap(seg.staticTrieColIds, seg.staticResultSlots, dest, encoder);
          writeColumnMap(seg.regularTrieColIds, seg.regularResultSlots, dest, encoder);
        }
        VIntCoding.writeUnsignedVInt32(seg.liveTrieBytes.length, dest, encoder);
        if (dest instanceof ByteBuf) {
          ((ByteBuf) dest).writeBytes(seg.liveTrieBytes);
        } else {
          for (int b = 0; b < seg.liveTrieBytes.length; b++) {
            encoder.writeByte(seg.liveTrieBytes[b], dest);
          }
        }
        if (seg.hasRowOrder()) {
          for (int k = 0; k < seg.rowOrder.length; k++) {
            VIntCoding.writeUnsignedVInt32(seg.rowOrder[k], dest, encoder);
          }
        }
      }
    }

    private static <B> void writeColumnMap(
        int[] trieColIds, int[] resultSlots, B dest, PrimitiveCodec<B> encoder) {
      VIntCoding.writeUnsignedVInt32(trieColIds.length, dest, encoder);
      for (int k = 0; k < trieColIds.length; k++) {
        VIntCoding.writeUnsignedVInt32(trieColIds[k], dest, encoder);
        VIntCoding.writeUnsignedVInt32(resultSlots[k], dest, encoder);
      }
    }

    @Override
    public int encodedSize(Message message) {
      TrieRows msg = (TrieRows) message;
      int size = msg.metadata.encodedSize(false, protocolVersion);
      if (msg.layout != null) {
        size += msg.layout.encodedSize(protocolVersion);
      }
      size += VIntCoding.computeUnsignedVIntSize(msg.segments.size());
      for (int i = 0; i < msg.segments.size(); i++) {
        Segment seg = msg.segments.get(i);
        size += 1 + VIntCoding.computeUnsignedVIntSize(seg.segmentRowCount);
        if (seg.isSinglePartition()) {
          int pkLen = seg.singlePartitionKey == null ? 0 : seg.singlePartitionKey.remaining();
          size += VIntCoding.computeUnsignedVIntSize(pkLen) + pkLen;
        }
        if (seg.hasColumnRemap()) {
          size += columnMapSize(seg.staticTrieColIds, seg.staticResultSlots);
          size += columnMapSize(seg.regularTrieColIds, seg.regularResultSlots);
        }
        size +=
            VIntCoding.computeUnsignedVIntSize(seg.liveTrieBytes.length) + seg.liveTrieBytes.length;
        if (seg.hasRowOrder()) {
          for (int k = 0; k < seg.rowOrder.length; k++) {
            size += VIntCoding.computeUnsignedVIntSize(seg.rowOrder[k]);
          }
        }
      }
      return size;
    }

    private static int columnMapSize(int[] trieColIds, int[] resultSlots) {
      int size = VIntCoding.computeUnsignedVIntSize(trieColIds.length);
      for (int k = 0; k < trieColIds.length; k++) {
        size += VIntCoding.computeUnsignedVIntSize(trieColIds[k]);
        size += VIntCoding.computeUnsignedVIntSize(resultSlots[k]);
      }
      return size;
    }

    @Override
    public <B> Message decode(B source, PrimitiveCodec<B> decoder) {
      RowsMetadata metadata = RowsMetadata.decode(source, decoder, false, protocolVersion);
      TrieLayoutDescriptor layout =
          hasNoMetadata(metadata)
              ? null
              : TrieLayoutDescriptor.decode(source, decoder, protocolVersion);
      int segmentCount = VIntCoding.readUnsignedVInt32(source, decoder);
      checkCountWithinSource(source, segmentCount, "segmentCount");
      List<Segment> segments = new ArrayList<>(Math.min(segmentCount, 64));
      for (int i = 0; i < segmentCount; i++) {
        byte flags = decoder.readByte(source);
        if ((flags & ~KNOWN_SEGMENT_FLAGS) != 0) {
          throw new IllegalArgumentException(
              "Unknown TRIE_ROWS segment flags: 0x" + Integer.toHexString(flags & 0xFF));
        }
        if ((flags & SEGMENT_FLAG_HAS_ROW_ORDER) != 0 && segmentCount != 1) {
          throw new IllegalArgumentException(
              "HAS_ROW_ORDER requires a single-segment TRIE_ROWS, got " + segmentCount);
        }
        int rowCount = VIntCoding.readUnsignedVInt32(source, decoder);
        ByteBuffer singlePk = null;
        if ((flags & SEGMENT_FLAG_SINGLE_PARTITION) != 0) {
          int pkLen = VIntCoding.readUnsignedVInt32(source, decoder);
          byte[] pkBytes = readExactBytes(source, decoder, pkLen);
          singlePk = ByteBuffer.wrap(pkBytes);
        }

        int[] sTrie = NO_IDS;
        int[] sSlots = NO_IDS;
        int[] rTrie = NO_IDS;
        int[] rSlots = NO_IDS;
        if ((flags & SEGMENT_FLAG_HAS_COLUMN_REMAP) != 0) {
          int staticCount = VIntCoding.readUnsignedVInt32(source, decoder);
          checkCountWithinSource(source, staticCount * 2L, "staticColumnMap");
          checkColumnMapCount(staticCount, layout);
          sTrie = new int[staticCount];
          sSlots = new int[staticCount];
          for (int s = 0; s < staticCount; s++) {
            sTrie[s] = VIntCoding.readUnsignedVInt32(source, decoder);
            sSlots[s] = VIntCoding.readUnsignedVInt32(source, decoder);
          }

          int regularCount = VIntCoding.readUnsignedVInt32(source, decoder);
          checkCountWithinSource(source, regularCount * 2L, "regularColumnMap");
          checkColumnMapCount(regularCount, layout);
          rTrie = new int[regularCount];
          rSlots = new int[regularCount];
          for (int r = 0; r < regularCount; r++) {
            rTrie[r] = VIntCoding.readUnsignedVInt32(source, decoder);
            rSlots[r] = VIntCoding.readUnsignedVInt32(source, decoder);
          }
          if (layout != null) {
            boolean[] mapped = new boolean[layout.projectionSlots.size()];
            checkResultSlots(sSlots, mapped);
            checkResultSlots(rSlots, mapped);
          }
        }

        int trieLen = VIntCoding.readUnsignedVInt32(source, decoder);
        byte[] trieBytes = readExactBytes(source, decoder, trieLen);
        int[] rowOrder = null;
        if ((flags & SEGMENT_FLAG_HAS_ROW_ORDER) != 0) {
          checkCountWithinSource(source, rowCount, "rowOrder");
          rowOrder = new int[rowCount];
          for (int k = 0; k < rowCount; k++) {
            rowOrder[k] = VIntCoding.readUnsignedVInt32(source, decoder);
          }
        }
        segments.add(
            new Segment(
                flags, rowCount, singlePk, sTrie, sSlots, rTrie, rSlots, trieBytes, rowOrder));
      }
      return new TrieRows(metadata, layout, segments);
    }

    /** A column map has at most one entry per projection slot. */
    private static void checkColumnMapCount(int count, TrieLayoutDescriptor layout) {
      if (layout != null && count > layout.projectionSlots.size()) {
        throw new IllegalArgumentException(
            "TRIE_ROWS column map has "
                + count
                + " entries for "
                + layout.projectionSlots.size()
                + " projection slots");
      }
    }

    private static void checkResultSlots(int[] resultSlots, boolean[] mapped) {
      int slotCount = mapped.length;
      for (int k = 0; k < resultSlots.length; k++) {
        int slot = resultSlots[k];
        if (slot < 0 || slot >= slotCount) {
          throw new IllegalArgumentException(
              "TRIE_ROWS column remap slot " + slot + " out of range for " + slotCount);
        }
        if (mapped[slot]) {
          throw new IllegalArgumentException("Duplicate TRIE_ROWS column remap slot " + slot);
        }
        mapped[slot] = true;
      }
    }

    private static <B> void checkCountWithinSource(B source, long minBytes, String fieldName) {
      if (minBytes < 0) {
        throw new IllegalArgumentException("Negative " + fieldName + " in TRIE_ROWS");
      }
      if (source instanceof ByteBuf && minBytes > ((ByteBuf) source).readableBytes()) {
        throw new IllegalArgumentException("Truncated " + fieldName + " in TRIE_ROWS");
      }
    }

    private static <B> byte[] readExactBytes(B source, PrimitiveCodec<B> decoder, int len) {
      if (len < 0) {
        throw new IllegalArgumentException("Negative byte length in TRIE_ROWS: " + len);
      }
      if (len == 0) {
        return new byte[0];
      }
      if (source instanceof ByteBuf) {
        ByteBuf bb = (ByteBuf) source;
        if (len > bb.readableBytes()) {
          throw new IllegalArgumentException("Truncated byte payload in TRIE_ROWS: " + len);
        }
        byte[] out = new byte[len];
        bb.readBytes(out);
        return out;
      }
      B slice = decoder.readRetainedSlice(source, len);
      try {
        byte[] out = new byte[len];
        for (int i = 0; i < len; i++) {
          out[i] = decoder.readByte(slice);
        }
        return out;
      } finally {
        decoder.release(slice);
      }
    }
  }

  /**
   * Lazy segment-by-segment row iterator decoding live tries into immutable {@link DefaultRow}s.
   */
  private static final class TrieRowIterator extends CountingIterator<Row> {
    private final TrieRows trieRows;
    private final ColumnDefinitions definitions;
    private final InternalDriverContext context;
    private final TrieLayoutDescriptor layout;

    private int segIdx = 0;
    private Segment curSeg;
    private int emittedInCurrentSegment;
    // Rows of a HAS_ROW_ORDER segment, in trie order, emitted through curSeg.rowOrder.
    private Row[] decodedRows;
    private int rowOrderPos;
    private OnDiskTrieCursor cursor;
    private boolean hasPendingEntry;
    // Trie column id feeding each projection slot of the current segment, or -1.
    private final int[] slotTrieColIds;
    // First projection slot fed by each static / regular trie column id of the current segment.
    private final Map<Integer, Integer> staticTrieToSlot = new HashMap<>();
    private final Map<Integer, Integer> regularTrieToSlot = new HashMap<>();

    // Current partition state, keyed by trie column id
    private ByteBuffer[] currentPkComps;
    private final Map<Integer, ByteBuffer> staticSimpleCells = new HashMap<>();
    private final Map<Integer, List<ComplexCell>> staticComplexCells = new HashMap<>();
    private final Map<Integer, ByteBuffer> staticComplexAssembled = new HashMap<>();
    private boolean partitionHadStaticData;
    private boolean partitionEmittedRegularRow;
    private boolean emittedStaticOnlyForCurrentPartition;

    // Reusable buffers for current regular row
    private final Map<Integer, ByteBuffer> rowSimpleCells = new HashMap<>();
    private final Map<Integer, List<ComplexCell>> rowComplexCells = new HashMap<>();

    private static final class ComplexCell {
      final ByteBuffer path;
      final ByteBuffer value;

      ComplexCell(ByteBuffer path, ByteBuffer value) {
        this.path = path;
        this.value = value;
      }
    }

    TrieRowIterator(
        TrieRows trieRows,
        TrieLayoutDescriptor layout,
        ColumnDefinitions definitions,
        InternalDriverContext context) {
      super(trieRows.totalRowCount());
      this.trieRows = trieRows;
      this.definitions = definitions;
      this.context = context;
      this.layout = layout;
      this.slotTrieColIds = new int[layout.projectionSlots.size()];
    }

    @Override
    protected Row computeNext() {
      while (true) {
        if (curSeg == null) {
          if (segIdx >= trieRows.segments.size()) {
            return endOfData();
          }
          initSegment(trieRows.segments.get(segIdx++));
          if (curSeg.rowOrder != null) {
            decodeAllRowsOfCurrentSegment();
          }
        }

        if (decodedRows != null) {
          if (rowOrderPos < decodedRows.length) {
            return decodedRows[curSeg.rowOrder[rowOrderPos++]];
          }
          decodedRows = null;
          curSeg = null;
          continue;
        }

        Row next = nextCountedRow();
        if (next != null) {
          return next;
        }
        curSeg = null;
      }
    }

    private void decodeAllRowsOfCurrentSegment() {
      Row[] rows = new Row[curSeg.segmentRowCount];
      Row next;
      while ((next = nextCountedRow()) != null) {
        rows[emittedInCurrentSegment - 1] = next;
      }
      this.decodedRows = rows;
      this.rowOrderPos = 0;
    }

    /**
     * Returns the next row of the current segment in trie order, or null once the segment is
     * exhausted and its declared row count matched.
     */
    private Row nextCountedRow() {
      Row next = nextRowInCurrentSegment();
      if (next != null) {
        emittedInCurrentSegment++;
        if (emittedInCurrentSegment > curSeg.segmentRowCount) {
          throw new IllegalStateException(
              "TRIE_ROWS segment emitted more rows than declared (" + curSeg.segmentRowCount + ")");
        }
        return next;
      }
      if (emittedInCurrentSegment != curSeg.segmentRowCount) {
        throw new IllegalStateException(
            "TRIE_ROWS segment row count mismatch: expected "
                + curSeg.segmentRowCount
                + ", decoded "
                + emittedInCurrentSegment);
      }
      return null;
    }

    private void initSegment(Segment seg) {
      this.curSeg = seg;
      this.emittedInCurrentSegment = 0;
      initColumnMapping(seg);
      this.staticSimpleCells.clear();
      this.staticComplexCells.clear();
      this.staticComplexAssembled.clear();
      this.partitionHadStaticData = false;
      this.partitionEmittedRegularRow = false;
      this.emittedStaticOnlyForCurrentPartition = false;
      this.currentPkComps = null;

      if (!seg.isSinglePartition() && seg.isReversed()) {
        throw new IllegalArgumentException(
            "REVERSED flag is not supported on multi-partition TRIE_ROWS segments");
      }
      // Both server trie writers finish with the root node last.
      int rootPos = seg.liveTrieBytes.length;
      if (rootPos == 0) {
        this.cursor = null;
        this.hasPendingEntry = false;
        return;
      }

      if (seg.isSinglePartition()) {
        this.currentPkComps =
            ByteComparableCodec.unpackPartitionKey(
                seg.singlePartitionKey, layout.partitionKeyTypes.size());
        if (seg.isReversed() && seg.hasStaticRow()) {
          // Seek 0x18 first on reversed single-partition segments so static columns are loaded
          // before the first descending regular row.
          OnDiskTrieCursor staticCursor =
              OnDiskTrieCursor.openChild(
                  seg.liveTrieBytes, rootPos, ByteComparableCodec.EXCLUDED, false);
          if (staticCursor != null) {
            loadStaticSubtree(staticCursor, 0);
          }
        }
        this.cursor = new OnDiskTrieCursor(seg.liveTrieBytes, rootPos, seg.isReversed());
      } else {
        this.cursor = new OnDiskTrieCursor(seg.liveTrieBytes, rootPos, false);
      }
      this.hasPendingEntry = this.cursor.nextPayload();
    }

    private void initColumnMapping(Segment seg) {
      Arrays.fill(slotTrieColIds, -1);
      staticTrieToSlot.clear();
      regularTrieToSlot.clear();
      List<TrieLayoutDescriptor.ProjectionSlot> slots = layout.projectionSlots;
      if (!seg.hasColumnRemap()) {
        int staticOrdinal = 0;
        int regularOrdinal = 0;
        for (int i = 0; i < slots.size(); i++) {
          TrieLayoutDescriptor.ProjectionSlot slot = slots.get(i);
          if (slot.isStatic()) {
            slotTrieColIds[i] = staticOrdinal;
            staticTrieToSlot.put(staticOrdinal++, i);
          } else if (slot.isRegular()) {
            slotTrieColIds[i] = regularOrdinal;
            regularTrieToSlot.put(regularOrdinal++, i);
          }
        }
        return;
      }
      mapColumns(seg.staticTrieColIds, seg.staticResultSlots, true, staticTrieToSlot);
      mapColumns(seg.regularTrieColIds, seg.regularResultSlots, false, regularTrieToSlot);
    }

    private void mapColumns(
        int[] trieColIds, int[] resultSlots, boolean isStatic, Map<Integer, Integer> trieToSlot) {
      for (int k = 0; k < trieColIds.length; k++) {
        int slotIdx = resultSlots[k];
        if (slotIdx < 0 || slotIdx >= slotTrieColIds.length) {
          throw new IllegalArgumentException(
              "TRIE_ROWS column remap slot "
                  + slotIdx
                  + " out of range for "
                  + slotTrieColIds.length);
        }
        TrieLayoutDescriptor.ProjectionSlot slot = layout.projectionSlots.get(slotIdx);
        if (isStatic ? !slot.isStatic() : !slot.isRegular()) {
          throw new IllegalArgumentException(
              "TRIE_ROWS "
                  + (isStatic ? "static" : "regular")
                  + " column remap targets slot "
                  + slotIdx
                  + " of source kind "
                  + slot.sourceKind);
        }
        if (slotTrieColIds[slotIdx] != -1) {
          throw new IllegalArgumentException("Duplicate TRIE_ROWS column remap slot " + slotIdx);
        }
        slotTrieColIds[slotIdx] = trieColIds[k];
        if (!trieToSlot.containsKey(trieColIds[k])) {
          trieToSlot.put(trieColIds[k], slotIdx);
        }
      }
    }

    private void loadStaticSubtree(OnDiskTrieCursor sc, int pathStart) {
      while (sc.nextPayload()) {
        int tag = sc.backingBuffer()[sc.payloadStart()] & 0xFF;
        if (tag == TYPE_CELL) {
          recordCell(
              sc.pathBytes(),
              pathStart,
              sc.pathLength(),
              sc.backingBuffer(),
              sc.payloadStart(),
              sc.payloadLength(),
              true);
          partitionHadStaticData = true;
        }
      }
    }

    private Row nextRowInCurrentSegment() {
      while (hasPendingEntry) {
        byte[] path = cursor.pathBytes();
        int pathLen = cursor.pathLength();
        byte[] buf = cursor.backingBuffer();
        int pStart = cursor.payloadStart();
        int pLen = cursor.payloadLength();
        int tag = buf[pStart] & 0xFF;

        if (tag == TYPE_PARTITION_MARKER || tag == TYPE_PARTITION_DATA) {
          // Emit a pending static-only partition before switching to the next partition.
          if (!curSeg.isSinglePartition()
              && currentPkComps != null
              && partitionHadStaticData
              && !partitionEmittedRegularRow
              && !emittedStaticOnlyForCurrentPartition) {
            emittedStaticOnlyForCurrentPartition = true;
            return buildRow(
                currentPkComps, new ByteBuffer[layout.clusteringComponents.size()], true);
          }

          if (!curSeg.isSinglePartition()) {
            ByteComparableCodec.Peekable p = new ByteComparableCodec.Peekable(path, 0, pathLen);
            ByteBuffer rawPk = ByteComparableCodec.decodeDecoratedKeyRawPk(layout.partitionerId, p);
            currentPkComps =
                ByteComparableCodec.unpackPartitionKey(rawPk, layout.partitionKeyTypes.size());
            staticSimpleCells.clear();
            staticComplexCells.clear();
            staticComplexAssembled.clear();
            partitionHadStaticData = false;
            partitionEmittedRegularRow = false;
            emittedStaticOnlyForCurrentPartition = false;
          }
          hasPendingEntry = cursor.nextPayload();
          continue;
        }

        if (tag == TYPE_LIVENESS || tag == TYPE_EMPTY_LIVENESS) {
          // Decode partition prefix (if multi-partition) + row prefix (static vs regular).
          ByteComparableCodec.Peekable p = new ByteComparableCodec.Peekable(path, 0, pathLen);
          if (!curSeg.isSinglePartition()) {
            ByteComparableCodec.decodeDecoratedKeyRawPk(layout.partitionerId, p);
          }
          int rowStart = p.pos();
          boolean isStatic =
              rowStart < pathLen && (path[rowStart] & 0xFF) == ByteComparableCodec.EXCLUDED;
          if (isStatic) {
            int staticPrefixEnd = rowStart + 1;
            byte[] staticPrefix = Arrays.copyOf(path, staticPrefixEnd);
            boolean skipStatic = curSeg.isSinglePartition() && curSeg.isReversed();
            hasPendingEntry = cursor.nextPayload();
            while (hasPendingEntry
                && startsWith(cursor.pathBytes(), cursor.pathLength(), staticPrefix)) {
              int cTag = cursor.backingBuffer()[cursor.payloadStart()] & 0xFF;
              if (cTag == TYPE_CELL) {
                partitionHadStaticData = true;
                if (!skipStatic) {
                  recordCell(
                      cursor.pathBytes(),
                      staticPrefixEnd,
                      cursor.pathLength(),
                      cursor.backingBuffer(),
                      cursor.payloadStart(),
                      cursor.payloadLength(),
                      true);
                }
              }
              hasPendingEntry = cursor.nextPayload();
            }
            continue;
          }

          ByteBuffer[] ckComps =
              ByteComparableCodec.decodeClustering(layout.clusteringComponents, p);
          int rowPrefixEnd = p.pos();
          byte[] rowPrefix = Arrays.copyOf(path, rowPrefixEnd);
          rowSimpleCells.clear();
          rowComplexCells.clear();

          hasPendingEntry = cursor.nextPayload();
          while (hasPendingEntry
              && startsWith(cursor.pathBytes(), cursor.pathLength(), rowPrefix)) {
            int cTag = cursor.backingBuffer()[cursor.payloadStart()] & 0xFF;
            if (cTag == TYPE_CELL) {
              recordCell(
                  cursor.pathBytes(),
                  rowPrefixEnd,
                  cursor.pathLength(),
                  cursor.backingBuffer(),
                  cursor.payloadStart(),
                  cursor.payloadLength(),
                  false);
            }
            hasPendingEntry = cursor.nextPayload();
          }

          if (curSeg.isReversed() && !rowComplexCells.isEmpty()) {
            // Reversed cursor visits cell paths in descending order; restore ascending OSS50 order.
            for (List<ComplexCell> cells : rowComplexCells.values()) {
              Collections.reverse(cells);
            }
          }

          partitionEmittedRegularRow = true;
          return buildRow(currentPkComps, ckComps, false);
        }

        // Skip any other unexpected marker cleanly.
        hasPendingEntry = cursor.nextPayload();
      }

      // End of segment: check if current partition had static-only data with no regular rows.
      if (currentPkComps != null
          && partitionHadStaticData
          && !partitionEmittedRegularRow
          && !emittedStaticOnlyForCurrentPartition) {
        emittedStaticOnlyForCurrentPartition = true;
        return buildRow(currentPkComps, new ByteBuffer[layout.clusteringComponents.size()], true);
      }
      return null;
    }

    private void recordCell(
        byte[] path,
        int colPathStart,
        int pathLen,
        byte[] buf,
        int pStart,
        int pLen,
        boolean isStatic) {
      ByteComparableCodec.Peekable p =
          new ByteComparableCodec.Peekable(path, colPathStart, pathLen);
      int trieColId = (int) ByteComparableCodec.decodeUnsignedVarInt(p);
      Integer slotIdx =
          isStatic ? staticTrieToSlot.get(trieColId) : regularTrieToSlot.get(trieColId);
      if (slotIdx == null) {
        return; // unprojected column
      }

      // Decode cell header to find zero-copy value slice [valStart..valEnd).
      VIntCoding.ByteCursor bc = new VIntCoding.ByteCursor(buf, pStart + 1, pStart + pLen);
      int flags = bc.readUnsignedByte();
      boolean isDeleted = (flags & CELL_IS_DELETED) != 0;
      boolean isExpiring = (flags & CELL_IS_EXPIRING) != 0;
      if (isDeleted) {
        return; // live trie contains only live cells, guard defensively
      }
      bc.readUnsignedVInt(); // tsDelta
      if (isExpiring) {
        bc.readUnsignedVInt(); // ldtDelta
        bc.readUnsignedVInt(); // ttlDelta
      }
      int valStart = bc.pos;
      int valLen = (pStart + pLen) - valStart;
      // Read-only zero-copy slice into owned segment liveTrieBytes.
      ByteBuffer valSlice = ByteBuffer.wrap(buf, valStart, valLen).slice().asReadOnlyBuffer();

      if (p.remaining() == 0) {
        // Simple column cell
        if (isStatic) {
          staticSimpleCells.put(trieColId, valSlice);
        } else {
          rowSimpleCells.put(trieColId, valSlice);
        }
      } else {
        // Complex column cell: decode cellPath using the slot's cellPathType
        RawType cellPathType = layout.projectionSlots.get(slotIdx).cellPathType;
        if (cellPathType == null) {
          return;
        }
        ByteBuffer cellPathVal = ByteComparableCodec.decodeCellPath(cellPathType, p);
        Map<Integer, List<ComplexCell>> target = isStatic ? staticComplexCells : rowComplexCells;
        target
            .computeIfAbsent(trieColId, k -> new ArrayList<>(4))
            .add(new ComplexCell(cellPathVal, valSlice));
      }
    }

    private Row buildRow(ByteBuffer[] pkComps, ByteBuffer[] ckComps, boolean staticOnly) {
      int colCount = layout.projectionSlots.size();
      List<ByteBuffer> data = new ArrayList<>(colCount);
      for (int i = 0; i < colCount; i++) {
        TrieLayoutDescriptor.ProjectionSlot slot = layout.projectionSlots.get(i);
        switch (slot.sourceKind) {
          case TrieLayoutDescriptor.SOURCE_PK_COMP:
            data.add(pkComps[slot.index] == null ? null : pkComps[slot.index].asReadOnlyBuffer());
            break;
          case TrieLayoutDescriptor.SOURCE_CK_COMP:
            data.add(
                staticOnly || ckComps[slot.index] == null
                    ? null
                    : ckComps[slot.index].asReadOnlyBuffer());
            break;
          case TrieLayoutDescriptor.SOURCE_STATIC_SIMPLE:
            {
              ByteBuffer bb = staticSimpleCells.get(slotTrieColIds[i]);
              data.add(bb == null ? null : bb.asReadOnlyBuffer());
              break;
            }
          case TrieLayoutDescriptor.SOURCE_STATIC_COMPLEX:
            {
              int trieColId = slotTrieColIds[i];
              ByteBuffer cached = staticComplexAssembled.get(trieColId);
              if (cached == null && staticComplexCells.containsKey(trieColId)) {
                cached =
                    assembleComplex(slot, staticComplexCells.get(trieColId), definitions.get(i));
                if (cached != null) {
                  staticComplexAssembled.put(trieColId, cached);
                }
              }
              data.add(cached == null ? null : cached.asReadOnlyBuffer());
              break;
            }
          case TrieLayoutDescriptor.SOURCE_REGULAR_SIMPLE:
            {
              ByteBuffer bb = staticOnly ? null : rowSimpleCells.get(slotTrieColIds[i]);
              data.add(bb == null ? null : bb.asReadOnlyBuffer());
              break;
            }
          case TrieLayoutDescriptor.SOURCE_REGULAR_COMPLEX:
            data.add(
                staticOnly
                    ? null
                    : assembleComplex(
                        slot, rowComplexCells.get(slotTrieColIds[i]), definitions.get(i)));
            break;
          default:
            data.add(null);
            break;
        }
      }
      return new DefaultRow(definitions, data, context);
    }

    private static ByteBuffer assembleComplex(
        TrieLayoutDescriptor.ProjectionSlot slot,
        List<ComplexCell> cells,
        ColumnDefinition colDef) {
      if (cells == null || cells.isEmpty()) {
        return null;
      }
      ByteArrayOutputStream out = new ByteArrayOutputStream(32);
      if (slot.complexKind == TrieLayoutDescriptor.COMPLEX_SET) {
        writeInt32(out, cells.size());
        for (int i = 0; i < cells.size(); i++) {
          writeSizedBuffer(out, cells.get(i).path);
        }
        return ByteBuffer.wrap(out.toByteArray()).asReadOnlyBuffer();
      }
      if (slot.complexKind == TrieLayoutDescriptor.COMPLEX_LIST) {
        writeInt32(out, cells.size());
        for (int i = 0; i < cells.size(); i++) {
          writeSizedBuffer(out, cells.get(i).value);
        }
        return ByteBuffer.wrap(out.toByteArray()).asReadOnlyBuffer();
      }
      if (slot.complexKind == TrieLayoutDescriptor.COMPLEX_MAP) {
        writeInt32(out, cells.size());
        for (int i = 0; i < cells.size(); i++) {
          ComplexCell c = cells.get(i);
          writeSizedBuffer(out, c.path);
          writeSizedBuffer(out, c.value);
        }
        return ByteBuffer.wrap(out.toByteArray()).asReadOnlyBuffer();
      }
      if (slot.complexKind == TrieLayoutDescriptor.COMPLEX_UDT) {
        int fieldCount = 0;
        if (colDef.getType() instanceof UserDefinedType) {
          fieldCount = ((UserDefinedType) colDef.getType()).getFieldTypes().size();
        }
        int maxIdx = fieldCount - 1;
        for (int i = 0; i < cells.size(); i++) {
          short idx = cells.get(i).path.getShort(cells.get(i).path.position());
          if (idx < 0) {
            throw new IllegalArgumentException("Negative UDT field index: " + idx);
          }
          if (idx > maxIdx) {
            maxIdx = idx;
          }
        }
        ByteBuffer[] fields = new ByteBuffer[maxIdx + 1];
        for (int i = 0; i < cells.size(); i++) {
          short idx = cells.get(i).path.getShort(cells.get(i).path.position());
          if (idx < fields.length) {
            fields[idx] = cells.get(i).value;
          }
        }
        for (int i = 0; i < fields.length; i++) {
          if (fields[i] == null) {
            writeInt32(out, -1);
          } else {
            writeSizedBuffer(out, fields[i]);
          }
        }
        return ByteBuffer.wrap(out.toByteArray()).asReadOnlyBuffer();
      }
      return null;
    }

    private static void writeInt32(ByteArrayOutputStream out, int v) {
      out.write((v >>> 24) & 0xFF);
      out.write((v >>> 16) & 0xFF);
      out.write((v >>> 8) & 0xFF);
      out.write(v & 0xFF);
    }

    private static void writeSizedBuffer(ByteArrayOutputStream out, ByteBuffer bb) {
      int len = bb.remaining();
      writeInt32(out, len);
      ByteBuffer dup = bb.duplicate();
      for (int i = 0; i < len; i++) {
        out.write(dup.get() & 0xFF);
      }
    }

    private static boolean startsWith(byte[] path, int pathLen, byte[] prefix) {
      if (pathLen < prefix.length) {
        return false;
      }
      for (int i = 0; i < prefix.length; i++) {
        if (path[i] != prefix[i]) {
          return false;
        }
      }
      return true;
    }
  }
}
