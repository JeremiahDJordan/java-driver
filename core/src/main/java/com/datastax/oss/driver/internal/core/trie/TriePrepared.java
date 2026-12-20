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
import com.datastax.oss.protocol.internal.ProtocolConstants;
import com.datastax.oss.protocol.internal.response.Result;
import com.datastax.oss.protocol.internal.response.result.Prepared;
import com.datastax.oss.protocol.internal.response.result.RowsMetadata;

/**
 * {@link Prepared} response extension carrying an optional {@link TrieWriteTemplate} when the
 * server sets {@code PreparedMetadata} flag bit {@code 0x10} on a {@code TRIE_FORMAT=1} connection.
 */
public final class TriePrepared extends Prepared {

  public static final int FLAG_HAS_TRIE_WRITE_TEMPLATE = 0x10;

  public final TrieWriteTemplate trieWriteTemplate;

  public TriePrepared(
      byte[] preparedQueryId,
      byte[] resultMetadataId,
      RowsMetadata variablesMetadata,
      RowsMetadata resultMetadata,
      TrieWriteTemplate trieWriteTemplate) {
    super(preparedQueryId, resultMetadataId, variablesMetadata, resultMetadata);
    this.trieWriteTemplate = trieWriteTemplate;
  }

  public static final class SubCodec extends Result.SubCodec {
    public SubCodec(int protocolVersion) {
      super(ProtocolConstants.ResultKind.PREPARED, protocolVersion);
    }

    @Override
    public <B> void encode(B dest, Message message, PrimitiveCodec<B> encoder) {
      Prepared prepared = (Prepared) message;
      encoder.writeShortBytes(prepared.preparedQueryId, dest);
      if (protocolVersion >= ProtocolConstants.Version.V5) {
        encoder.writeShortBytes(prepared.resultMetadataId, dest);
      }
      prepared.variablesMetadata.encode(dest, encoder, true, protocolVersion);
      if (prepared instanceof TriePrepared) {
        TrieWriteTemplate tpl = ((TriePrepared) prepared).trieWriteTemplate;
        if (tpl != null && (prepared.variablesMetadata.flags & FLAG_HAS_TRIE_WRITE_TEMPLATE) != 0) {
          tpl.encode(dest, encoder, protocolVersion);
        }
      }
      prepared.resultMetadata.encode(dest, encoder, false, protocolVersion);
    }

    @Override
    public int encodedSize(Message message) {
      Prepared prepared = (Prepared) message;
      int size = PrimitiveSizes.sizeOfShortBytes(prepared.preparedQueryId);
      if (protocolVersion >= ProtocolConstants.Version.V5) {
        size += PrimitiveSizes.sizeOfShortBytes(prepared.resultMetadataId);
      }
      size += prepared.variablesMetadata.encodedSize(true, protocolVersion);
      if (prepared instanceof TriePrepared) {
        TrieWriteTemplate tpl = ((TriePrepared) prepared).trieWriteTemplate;
        if (tpl != null && (prepared.variablesMetadata.flags & FLAG_HAS_TRIE_WRITE_TEMPLATE) != 0) {
          size += tpl.encodedSize(protocolVersion);
        }
      }
      size += prepared.resultMetadata.encodedSize(false, protocolVersion);
      return size;
    }

    @Override
    public <B> Message decode(B source, PrimitiveCodec<B> decoder) {
      byte[] preparedQueryId = decoder.readShortBytes(source);
      byte[] resultMetadataId =
          protocolVersion >= ProtocolConstants.Version.V5 ? decoder.readShortBytes(source) : null;
      RowsMetadata variablesMetadata = RowsMetadata.decode(source, decoder, true, protocolVersion);
      TrieWriteTemplate template = null;
      if (protocolVersion >= ProtocolConstants.Version.V5
          && (variablesMetadata.flags & FLAG_HAS_TRIE_WRITE_TEMPLATE) != 0) {
        template = TrieWriteTemplate.decode(source, decoder, protocolVersion);
      }
      RowsMetadata resultMetadata = RowsMetadata.decode(source, decoder, false, protocolVersion);
      if (template != null) {
        return new TriePrepared(
            preparedQueryId, resultMetadataId, variablesMetadata, resultMetadata, template);
      }
      return new Prepared(preparedQueryId, resultMetadataId, variablesMetadata, resultMetadata);
    }
  }
}
