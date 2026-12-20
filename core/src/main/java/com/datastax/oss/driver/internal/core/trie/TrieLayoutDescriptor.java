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
import com.datastax.oss.protocol.internal.response.result.RawType;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;

/**
 * Table and projection layout carried on a {@link TrieRows} response whenever it includes result
 * metadata; it is omitted when the request skipped metadata, and is then resolved from the prepared
 * statement for the same {@code result_metadata_id}.
 *
 * <p>Static and regular projection slots carry no column index: a segment maps its trie column ids
 * to them either by position among the static or regular slots, or through an explicit remap.
 */
public final class TrieLayoutDescriptor {

  public static final byte PARTITIONER_MURMUR3 = 0;
  public static final byte PARTITIONER_BYTE_ORDERED = 1;
  public static final byte PARTITIONER_RANDOM = 2;

  public static final byte SOURCE_PK_COMP = 0;
  public static final byte SOURCE_CK_COMP = 1;
  public static final byte SOURCE_STATIC_SIMPLE = 2;
  public static final byte SOURCE_STATIC_COMPLEX = 3;
  public static final byte SOURCE_REGULAR_SIMPLE = 4;
  public static final byte SOURCE_REGULAR_COMPLEX = 5;

  public static final byte COMPLEX_NONE = -1;
  public static final byte COMPLEX_MAP = 0;
  public static final byte COMPLEX_SET = 1;
  public static final byte COMPLEX_LIST = 2;
  public static final byte COMPLEX_UDT = 3;

  public static final class ClusteringComponent {
    public final RawType baseType;
    public final boolean reversed;

    public ClusteringComponent(RawType baseType, boolean reversed) {
      this.baseType = baseType;
      this.reversed = reversed;
    }

    @Override
    public boolean equals(Object o) {
      if (this == o) return true;
      if (!(o instanceof ClusteringComponent)) return false;
      ClusteringComponent that = (ClusteringComponent) o;
      return reversed == that.reversed && baseType.equals(that.baseType);
    }

    @Override
    public int hashCode() {
      return Objects.hash(baseType, reversed);
    }
  }

  public static final class ProjectionSlot {
    public final byte sourceKind;
    /** Component position for {@code SOURCE_PK_COMP} and {@code SOURCE_CK_COMP}, else -1. */
    public final int index;

    public final byte complexKind;
    public final RawType cellPathType;

    public ProjectionSlot(byte sourceKind, int index, byte complexKind, RawType cellPathType) {
      this.sourceKind = sourceKind;
      this.index = index;
      this.complexKind = complexKind;
      this.cellPathType = cellPathType;
    }

    public boolean isKeyComponent() {
      return sourceKind == SOURCE_PK_COMP || sourceKind == SOURCE_CK_COMP;
    }

    public boolean isStatic() {
      return sourceKind == SOURCE_STATIC_SIMPLE || sourceKind == SOURCE_STATIC_COMPLEX;
    }

    public boolean isRegular() {
      return sourceKind == SOURCE_REGULAR_SIMPLE || sourceKind == SOURCE_REGULAR_COMPLEX;
    }

    public boolean isComplex() {
      return sourceKind == SOURCE_STATIC_COMPLEX || sourceKind == SOURCE_REGULAR_COMPLEX;
    }

    @Override
    public boolean equals(Object o) {
      if (this == o) return true;
      if (!(o instanceof ProjectionSlot)) return false;
      ProjectionSlot that = (ProjectionSlot) o;
      return sourceKind == that.sourceKind
          && index == that.index
          && complexKind == that.complexKind
          && Objects.equals(cellPathType, that.cellPathType);
    }

    @Override
    public int hashCode() {
      return Objects.hash(sourceKind, index, complexKind, cellPathType);
    }
  }

  public final byte partitionerId;
  public final List<RawType> partitionKeyTypes;
  public final List<ClusteringComponent> clusteringComponents;
  public final List<ProjectionSlot> projectionSlots;

  public TrieLayoutDescriptor(
      byte partitionerId,
      List<RawType> partitionKeyTypes,
      List<ClusteringComponent> clusteringComponents,
      List<ProjectionSlot> projectionSlots) {
    this.partitionerId = partitionerId;
    this.partitionKeyTypes = Collections.unmodifiableList(new ArrayList<>(partitionKeyTypes));
    this.clusteringComponents = Collections.unmodifiableList(new ArrayList<>(clusteringComponents));
    this.projectionSlots = Collections.unmodifiableList(new ArrayList<>(projectionSlots));
  }

  public static <B> TrieLayoutDescriptor decode(
      B source, PrimitiveCodec<B> decoder, int protocolVersion) {
    byte partId = decoder.readByte(source);
    if (partId < PARTITIONER_MURMUR3 || partId > PARTITIONER_RANDOM) {
      throw new IllegalArgumentException("Unsupported partitioner id: " + partId);
    }

    int pkCount = VIntCoding.readUnsignedVInt32(source, decoder);
    List<RawType> pkTypes = new ArrayList<>(Math.min(pkCount, 16));
    for (int i = 0; i < pkCount; i++) {
      pkTypes.add(RawType.decode(source, decoder, protocolVersion));
    }

    int ckCount = VIntCoding.readUnsignedVInt32(source, decoder);
    List<ClusteringComponent> ckComps = new ArrayList<>(Math.min(ckCount, 16));
    for (int i = 0; i < ckCount; i++) {
      RawType baseType = RawType.decode(source, decoder, protocolVersion);
      boolean reversed = decoder.readByte(source) != 0;
      ckComps.add(new ClusteringComponent(baseType, reversed));
    }

    int slotCount = VIntCoding.readUnsignedVInt32(source, decoder);
    List<ProjectionSlot> slots = new ArrayList<>(Math.min(slotCount, 64));
    for (int i = 0; i < slotCount; i++) {
      byte sourceKind = decoder.readByte(source);
      int idx = -1;
      byte complexKind = COMPLEX_NONE;
      RawType cellPathType = null;
      if (sourceKind == SOURCE_PK_COMP || sourceKind == SOURCE_CK_COMP) {
        idx = VIntCoding.readUnsignedVInt32(source, decoder);
        int componentCount = (sourceKind == SOURCE_PK_COMP) ? pkCount : ckCount;
        if (idx < 0 || idx >= componentCount) {
          throw new IllegalArgumentException(
              "Projection slot "
                  + i
                  + " references "
                  + (sourceKind == SOURCE_PK_COMP ? "partition" : "clustering")
                  + " key component "
                  + idx
                  + " of "
                  + componentCount);
        }
      } else if (sourceKind == SOURCE_STATIC_COMPLEX || sourceKind == SOURCE_REGULAR_COMPLEX) {
        complexKind = decoder.readByte(source);
        if (complexKind < COMPLEX_MAP || complexKind > COMPLEX_UDT) {
          throw new IllegalArgumentException(
              "Invalid complex kind " + complexKind + " for projection slot " + i);
        }
        cellPathType = RawType.decode(source, decoder, protocolVersion);
      } else if (sourceKind != SOURCE_STATIC_SIMPLE && sourceKind != SOURCE_REGULAR_SIMPLE) {
        throw new IllegalArgumentException("Invalid projection source kind: " + sourceKind);
      }
      slots.add(new ProjectionSlot(sourceKind, idx, complexKind, cellPathType));
    }
    return new TrieLayoutDescriptor(partId, pkTypes, ckComps, slots);
  }

  public <B> void encode(B dest, PrimitiveCodec<B> encoder, int protocolVersion) {
    encoder.writeByte(partitionerId, dest);
    VIntCoding.writeUnsignedVInt32(partitionKeyTypes.size(), dest, encoder);
    for (RawType pkType : partitionKeyTypes) {
      pkType.encode(dest, encoder, protocolVersion);
    }
    VIntCoding.writeUnsignedVInt32(clusteringComponents.size(), dest, encoder);
    for (ClusteringComponent cc : clusteringComponents) {
      cc.baseType.encode(dest, encoder, protocolVersion);
      encoder.writeByte((byte) (cc.reversed ? 1 : 0), dest);
    }
    VIntCoding.writeUnsignedVInt32(projectionSlots.size(), dest, encoder);
    for (ProjectionSlot slot : projectionSlots) {
      encoder.writeByte(slot.sourceKind, dest);
      if (slot.isKeyComponent()) {
        VIntCoding.writeUnsignedVInt32(slot.index, dest, encoder);
      }
      if (slot.isComplex()) {
        encoder.writeByte(slot.complexKind, dest);
        slot.cellPathType.encode(dest, encoder, protocolVersion);
      }
    }
  }

  public int encodedSize(int protocolVersion) {
    int size = 1;
    size += VIntCoding.computeUnsignedVIntSize(partitionKeyTypes.size());
    for (RawType pkType : partitionKeyTypes) {
      size += pkType.encodedSize(protocolVersion);
    }
    size += VIntCoding.computeUnsignedVIntSize(clusteringComponents.size());
    for (ClusteringComponent cc : clusteringComponents) {
      size += cc.baseType.encodedSize(protocolVersion) + 1;
    }
    size += VIntCoding.computeUnsignedVIntSize(projectionSlots.size());
    for (ProjectionSlot slot : projectionSlots) {
      size += 1;
      if (slot.isKeyComponent()) {
        size += VIntCoding.computeUnsignedVIntSize(slot.index);
      }
      if (slot.isComplex()) {
        size += 1 + slot.cellPathType.encodedSize(protocolVersion);
      }
    }
    return size;
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (!(o instanceof TrieLayoutDescriptor)) return false;
    TrieLayoutDescriptor that = (TrieLayoutDescriptor) o;
    return partitionerId == that.partitionerId
        && partitionKeyTypes.equals(that.partitionKeyTypes)
        && clusteringComponents.equals(that.clusteringComponents)
        && projectionSlots.equals(that.projectionSlots);
  }

  @Override
  public int hashCode() {
    return Objects.hash(partitionerId, partitionKeyTypes, clusteringComponents, projectionSlots);
  }
}
