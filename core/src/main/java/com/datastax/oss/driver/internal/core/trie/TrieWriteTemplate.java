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
import com.datastax.oss.protocol.internal.PrimitiveSizes;
import com.datastax.oss.protocol.internal.response.result.RawType;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.UUID;

/**
 * Client-side representation of Cassandra's {@code PREPARE} {@code TrieWriteTemplate} (flag {@code
 * 0x10}).
 */
public final class TrieWriteTemplate {

  public static final byte TEMPLATE_VERSION_1 = 1;

  public static final byte KIND_INSERT = 0;
  public static final byte KIND_UPDATE = 1;
  public static final byte KIND_DELETE = 2;

  public static final class ColumnBinding {
    public final String columnName;
    public final boolean isStatic;
    public final int trieColId;
    public final int bindIndex;
    public final byte complexKind;
    public final RawType cellPathType;
    public final RawType valueType;
    public final boolean isDeletion;

    public ColumnBinding(
        String columnName,
        boolean isStatic,
        int trieColId,
        int bindIndex,
        byte complexKind,
        RawType cellPathType,
        RawType valueType,
        boolean isDeletion) {
      this.columnName = columnName;
      this.isStatic = isStatic;
      this.trieColId = trieColId;
      this.bindIndex = bindIndex;
      this.complexKind = complexKind;
      this.cellPathType = cellPathType;
      this.valueType = valueType;
      this.isDeletion = isDeletion;
    }

    public boolean isComplex() {
      return complexKind != TrieLayoutDescriptor.COMPLEX_NONE;
    }

    @Override
    public boolean equals(Object o) {
      if (this == o) return true;
      if (!(o instanceof ColumnBinding)) return false;
      ColumnBinding that = (ColumnBinding) o;
      return isStatic == that.isStatic
          && trieColId == that.trieColId
          && bindIndex == that.bindIndex
          && complexKind == that.complexKind
          && isDeletion == that.isDeletion
          && columnName.equals(that.columnName)
          && Objects.equals(cellPathType, that.cellPathType)
          && valueType.equals(that.valueType);
    }

    @Override
    public int hashCode() {
      return Objects.hash(
          columnName,
          isStatic,
          trieColId,
          bindIndex,
          complexKind,
          cellPathType,
          valueType,
          isDeletion);
    }
  }

  public final byte templateVersion;
  public final UUID tableId;
  public final long templateSchemaFingerprint;
  public final byte statementKind;
  public final int defaultTtl;
  public final byte partitionerId;
  public final int timestampBindIndex;
  public final int ttlBindIndex;
  public final List<RawType> pkTypes;
  public final int[] pkBindIndexes;
  public final List<TrieLayoutDescriptor.ClusteringComponent> ckComponents;
  public final int[] ckBindIndexes;
  public final List<ColumnBinding> columnBindings;

  public TrieWriteTemplate(
      byte templateVersion,
      UUID tableId,
      long templateSchemaFingerprint,
      byte statementKind,
      int defaultTtl,
      byte partitionerId,
      int timestampBindIndex,
      int ttlBindIndex,
      List<RawType> pkTypes,
      int[] pkBindIndexes,
      List<TrieLayoutDescriptor.ClusteringComponent> ckComponents,
      int[] ckBindIndexes,
      List<ColumnBinding> columnBindings) {
    this.templateVersion = templateVersion;
    this.tableId = tableId;
    this.templateSchemaFingerprint = templateSchemaFingerprint;
    this.statementKind = statementKind;
    this.defaultTtl = defaultTtl;
    this.partitionerId = partitionerId;
    this.timestampBindIndex = timestampBindIndex;
    this.ttlBindIndex = ttlBindIndex;
    this.pkTypes = Collections.unmodifiableList(new ArrayList<>(pkTypes));
    this.pkBindIndexes = pkBindIndexes.clone();
    this.ckComponents = Collections.unmodifiableList(new ArrayList<>(ckComponents));
    this.ckBindIndexes = ckBindIndexes.clone();
    this.columnBindings = Collections.unmodifiableList(new ArrayList<>(columnBindings));
  }

  public boolean isPartitionLevelDelete() {
    return statementKind == KIND_DELETE && columnBindings.isEmpty() && ckBindIndexes.length == 0;
  }

  public boolean isPointRowDelete() {
    return statementKind == KIND_DELETE
        && columnBindings.isEmpty()
        && ckBindIndexes.length == ckComponents.size()
        && !ckComponents.isEmpty();
  }

  public static <B> TrieWriteTemplate decode(
      B source, PrimitiveCodec<B> decoder, int protocolVersion) {
    byte tplVer = decoder.readByte(source);
    if (tplVer != TEMPLATE_VERSION_1) {
      throw new IllegalArgumentException("Unsupported TrieWriteTemplate version: " + tplVer);
    }
    long msb = decoder.readLong(source);
    long lsb = decoder.readLong(source);
    UUID tableId = new UUID(msb, lsb);
    long fingerprint = decoder.readLong(source);
    byte stmtKind = decoder.readByte(source);
    int defaultTtl = VIntCoding.readUnsignedVInt32(source, decoder);
    byte partitionerId = decoder.readByte(source);
    int tsBindIdx = (int) VIntCoding.readSignedVInt(source, decoder);
    int ttlBindIdx = (int) VIntCoding.readSignedVInt(source, decoder);

    int pkCount = VIntCoding.readUnsignedVInt32(source, decoder);
    if (pkCount > 4096) {
      throw new IllegalArgumentException("Excessive TrieWriteTemplate pkCount: " + pkCount);
    }
    List<RawType> pkTypes = new ArrayList<>(Math.min(pkCount, 16));
    int[] pkBindIndexes = new int[pkCount];
    for (int i = 0; i < pkCount; i++) {
      pkTypes.add(RawType.decode(source, decoder, protocolVersion));
      pkBindIndexes[i] = (int) VIntCoding.readSignedVInt(source, decoder);
    }

    int ckCount = VIntCoding.readUnsignedVInt32(source, decoder);
    if (ckCount > 4096) {
      throw new IllegalArgumentException("Excessive TrieWriteTemplate ckCount: " + ckCount);
    }
    List<TrieLayoutDescriptor.ClusteringComponent> ckComponents =
        new ArrayList<>(Math.min(ckCount, 16));
    for (int i = 0; i < ckCount; i++) {
      RawType baseType = RawType.decode(source, decoder, protocolVersion);
      boolean reversed = decoder.readByte(source) != 0;
      ckComponents.add(new TrieLayoutDescriptor.ClusteringComponent(baseType, reversed));
    }
    int ckBindCount = VIntCoding.readUnsignedVInt32(source, decoder);
    if (ckBindCount > 4096) {
      throw new IllegalArgumentException("Excessive TrieWriteTemplate ckBindCount: " + ckBindCount);
    }
    int[] ckBindIndexes = new int[ckBindCount];
    for (int i = 0; i < ckBindCount; i++) {
      ckBindIndexes[i] = (int) VIntCoding.readSignedVInt(source, decoder);
    }

    int colCount = VIntCoding.readUnsignedVInt32(source, decoder);
    if (colCount > 65536) {
      throw new IllegalArgumentException("Excessive TrieWriteTemplate colCount: " + colCount);
    }
    List<ColumnBinding> colBindings = new ArrayList<>(Math.min(colCount, 64));
    for (int i = 0; i < colCount; i++) {
      byte flags = decoder.readByte(source);
      boolean isStatic = (flags & 0x01) != 0;
      boolean isDeletion = (flags & 0x02) != 0;
      String colName = decoder.readString(source);
      int trieColId = VIntCoding.readUnsignedVInt32(source, decoder);
      int bindIdx = (int) VIntCoding.readSignedVInt(source, decoder);
      byte complexKind = decoder.readByte(source);
      RawType cellPathType =
          complexKind != TrieLayoutDescriptor.COMPLEX_NONE
              ? RawType.decode(source, decoder, protocolVersion)
              : null;
      RawType valueType = RawType.decode(source, decoder, protocolVersion);
      colBindings.add(
          new ColumnBinding(
              colName,
              isStatic,
              trieColId,
              bindIdx,
              complexKind,
              cellPathType,
              valueType,
              isDeletion));
    }

    return new TrieWriteTemplate(
        tplVer,
        tableId,
        fingerprint,
        stmtKind,
        defaultTtl,
        partitionerId,
        tsBindIdx,
        ttlBindIdx,
        pkTypes,
        pkBindIndexes,
        ckComponents,
        ckBindIndexes,
        colBindings);
  }

  public <B> void encode(B dest, PrimitiveCodec<B> encoder, int protocolVersion) {
    encoder.writeByte(templateVersion, dest);
    encoder.writeLong(tableId.getMostSignificantBits(), dest);
    encoder.writeLong(tableId.getLeastSignificantBits(), dest);
    encoder.writeLong(templateSchemaFingerprint, dest);
    encoder.writeByte(statementKind, dest);
    VIntCoding.writeUnsignedVInt32(defaultTtl, dest, encoder);
    encoder.writeByte(partitionerId, dest);
    VIntCoding.writeSignedVInt(timestampBindIndex, dest, encoder);
    VIntCoding.writeSignedVInt(ttlBindIndex, dest, encoder);

    VIntCoding.writeUnsignedVInt32(pkTypes.size(), dest, encoder);
    for (int i = 0; i < pkTypes.size(); i++) {
      pkTypes.get(i).encode(dest, encoder, protocolVersion);
      VIntCoding.writeSignedVInt(pkBindIndexes[i], dest, encoder);
    }

    VIntCoding.writeUnsignedVInt32(ckComponents.size(), dest, encoder);
    for (int i = 0; i < ckComponents.size(); i++) {
      TrieLayoutDescriptor.ClusteringComponent cc = ckComponents.get(i);
      cc.baseType.encode(dest, encoder, protocolVersion);
      encoder.writeByte((byte) (cc.reversed ? 1 : 0), dest);
    }
    VIntCoding.writeUnsignedVInt32(ckBindIndexes.length, dest, encoder);
    for (int i = 0; i < ckBindIndexes.length; i++) {
      VIntCoding.writeSignedVInt(ckBindIndexes[i], dest, encoder);
    }

    VIntCoding.writeUnsignedVInt32(columnBindings.size(), dest, encoder);
    for (int i = 0; i < columnBindings.size(); i++) {
      ColumnBinding cb = columnBindings.get(i);
      byte flags = (byte) ((cb.isStatic ? 0x01 : 0) | (cb.isDeletion ? 0x02 : 0));
      encoder.writeByte(flags, dest);
      encoder.writeString(cb.columnName, dest);
      VIntCoding.writeUnsignedVInt32(cb.trieColId, dest, encoder);
      VIntCoding.writeSignedVInt(cb.bindIndex, dest, encoder);
      encoder.writeByte(cb.complexKind, dest);
      if (cb.complexKind != TrieLayoutDescriptor.COMPLEX_NONE) {
        cb.cellPathType.encode(dest, encoder, protocolVersion);
      }
      cb.valueType.encode(dest, encoder, protocolVersion);
    }
  }

  public int encodedSize(int protocolVersion) {
    int size =
        1
            + 16
            + 8
            + 1
            + VIntCoding.computeUnsignedVIntSize(defaultTtl)
            + 1
            + VIntCoding.computeVIntSize(timestampBindIndex)
            + VIntCoding.computeVIntSize(ttlBindIndex);

    size += VIntCoding.computeUnsignedVIntSize(pkTypes.size());
    for (int i = 0; i < pkTypes.size(); i++) {
      size += pkTypes.get(i).encodedSize(protocolVersion);
      size += VIntCoding.computeVIntSize(pkBindIndexes[i]);
    }

    size += VIntCoding.computeUnsignedVIntSize(ckComponents.size());
    for (int i = 0; i < ckComponents.size(); i++) {
      size += ckComponents.get(i).baseType.encodedSize(protocolVersion) + 1;
    }
    size += VIntCoding.computeUnsignedVIntSize(ckBindIndexes.length);
    for (int i = 0; i < ckBindIndexes.length; i++) {
      size += VIntCoding.computeVIntSize(ckBindIndexes[i]);
    }

    size += VIntCoding.computeUnsignedVIntSize(columnBindings.size());
    for (int i = 0; i < columnBindings.size(); i++) {
      ColumnBinding cb = columnBindings.get(i);
      size +=
          1
              + PrimitiveSizes.sizeOfString(cb.columnName)
              + VIntCoding.computeUnsignedVIntSize(cb.trieColId)
              + VIntCoding.computeVIntSize(cb.bindIndex)
              + 1;
      if (cb.complexKind != TrieLayoutDescriptor.COMPLEX_NONE) {
        size += cb.cellPathType.encodedSize(protocolVersion);
      }
      size += cb.valueType.encodedSize(protocolVersion);
    }
    return size;
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (!(o instanceof TrieWriteTemplate)) return false;
    TrieWriteTemplate that = (TrieWriteTemplate) o;
    return templateVersion == that.templateVersion
        && templateSchemaFingerprint == that.templateSchemaFingerprint
        && statementKind == that.statementKind
        && defaultTtl == that.defaultTtl
        && partitionerId == that.partitionerId
        && timestampBindIndex == that.timestampBindIndex
        && ttlBindIndex == that.ttlBindIndex
        && tableId.equals(that.tableId)
        && pkTypes.equals(that.pkTypes)
        && Arrays.equals(pkBindIndexes, that.pkBindIndexes)
        && ckComponents.equals(that.ckComponents)
        && Arrays.equals(ckBindIndexes, that.ckBindIndexes)
        && columnBindings.equals(that.columnBindings);
  }

  @Override
  public int hashCode() {
    int h =
        Objects.hash(
            templateVersion,
            tableId,
            templateSchemaFingerprint,
            statementKind,
            defaultTtl,
            partitionerId,
            timestampBindIndex,
            ttlBindIndex,
            pkTypes,
            ckComponents,
            columnBindings);
    h = 31 * h + Arrays.hashCode(pkBindIndexes);
    h = 31 * h + Arrays.hashCode(ckBindIndexes);
    return h;
  }
}
