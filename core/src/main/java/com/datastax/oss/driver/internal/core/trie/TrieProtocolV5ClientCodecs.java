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

import com.datastax.oss.protocol.internal.FrameCodec;
import com.datastax.oss.protocol.internal.ProtocolConstants;
import com.datastax.oss.protocol.internal.request.AuthResponse;
import com.datastax.oss.protocol.internal.request.Batch;
import com.datastax.oss.protocol.internal.request.Execute;
import com.datastax.oss.protocol.internal.request.Options;
import com.datastax.oss.protocol.internal.request.Prepare;
import com.datastax.oss.protocol.internal.request.Query;
import com.datastax.oss.protocol.internal.request.Register;
import com.datastax.oss.protocol.internal.request.Startup;
import com.datastax.oss.protocol.internal.response.AuthChallenge;
import com.datastax.oss.protocol.internal.response.AuthSuccess;
import com.datastax.oss.protocol.internal.response.Authenticate;
import com.datastax.oss.protocol.internal.response.Error;
import com.datastax.oss.protocol.internal.response.Event;
import com.datastax.oss.protocol.internal.response.Ready;
import com.datastax.oss.protocol.internal.response.Result;
import com.datastax.oss.protocol.internal.response.Supported;
import com.datastax.oss.protocol.internal.response.result.DefaultRows;
import com.datastax.oss.protocol.internal.response.result.SchemaChange;
import com.datastax.oss.protocol.internal.response.result.SetKeyspace;
import com.datastax.oss.protocol.internal.response.result.Void;

/**
 * Protocol V5 client {@link FrameCodec.CodecGroup} extending the standard V5 codecs with CEP-57
 * Stage B3 messages ({@link TrieRows} kind 6, {@link TriePrepared} flag {@code 0x10}, and {@link
 * TrieMutation} opcode 17) without requiring a fork of {@code native-protocol}.
 */
public class TrieProtocolV5ClientCodecs implements FrameCodec.CodecGroup {

  @Override
  public void registerCodecs(Registry registry) {
    int v5 = ProtocolConstants.Version.V5;
    registry
        .addEncoder(new AuthResponse.Codec(v5))
        .addEncoder(new Batch.Codec(v5))
        .addEncoder(new Execute.Codec(v5))
        .addEncoder(new Options.Codec(v5))
        .addEncoder(new Prepare.Codec(v5))
        .addEncoder(new Query.Codec(v5))
        .addEncoder(new Register.Codec(v5))
        .addEncoder(new Startup.Codec(v5))
        .addEncoder(new TrieMutation.Codec(v5));

    registry
        .addDecoder(new AuthChallenge.Codec(v5))
        .addDecoder(new Authenticate.Codec(v5))
        .addDecoder(new AuthSuccess.Codec(v5))
        .addDecoder(new Error.Codec(v5))
        .addDecoder(new Event.Codec(v5))
        .addDecoder(new Ready.Codec(v5))
        .addDecoder(
            new Result.Codec(
                v5,
                new Void.SubCodec(v5),
                new DefaultRows.SubCodec(v5),
                new SetKeyspace.SubCodec(v5),
                new TriePrepared.SubCodec(v5),
                new SchemaChange.SubCodec(v5),
                new TrieRows.SubCodec(v5)))
        .addDecoder(new Supported.Codec(v5));
  }
}
