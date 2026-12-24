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
package com.datastax.oss.driver.internal.core.cql;

import static com.datastax.oss.driver.Assertions.assertThat;
import static com.datastax.oss.driver.internal.core.cql.CqlRequestHandlerTest.definitions;
import static com.datastax.oss.driver.internal.core.cql.CqlRequestHandlerTest.layout;
import static com.datastax.oss.driver.internal.core.cql.CqlRequestHandlerTest.preparedStatement;
import static com.datastax.oss.driver.internal.core.cql.CqlRequestHandlerTest.specs;

import com.datastax.oss.protocol.internal.util.Bytes;
import java.nio.ByteBuffer;
import org.junit.Test;

public class DefaultPreparedStatementTest {

  private static final ByteBuffer ID1 = Bytes.fromHexString("0x0101");
  private static final ByteBuffer ID2 = Bytes.fromHexString("0x0202");

  @Test
  public void should_cache_trie_layout_for_current_result_metadata() {
    DefaultPreparedStatement ps = preparedStatement(ID1, specs("ck", "v"));
    DefaultPreparedStatement.ResultMetadata snapshot = ps.getResultMetadataSnapshot();

    assertThat(ps.cacheTrieLayout(snapshot, layout(2))).isTrue();
    assertThat(ps.getResultMetadataSnapshot().getTrieLayout()).isEqualTo(layout(2));
    assertThat(ps.getResultMetadataSnapshot().getResultMetadataId()).isEqualTo(ID1);
  }

  @Test
  public void should_not_cache_trie_layout_after_result_metadata_changed() {
    DefaultPreparedStatement ps = preparedStatement(ID1, specs("ck", "v"));
    DefaultPreparedStatement.ResultMetadata stale = ps.getResultMetadataSnapshot();
    ps.setResultMetadata(ID2, definitions(specs("ck", "v", "w")), layout(3));

    assertThat(ps.cacheTrieLayout(stale, layout(2))).isFalse();
    DefaultPreparedStatement.ResultMetadata current = ps.getResultMetadataSnapshot();
    assertThat(current.getResultMetadataId()).isEqualTo(ID2);
    assertThat(current.getResultSetDefinitions().size()).isEqualTo(3);
    assertThat(current.getTrieLayout()).isEqualTo(layout(3));
  }

  @Test
  public void should_not_cache_trie_layout_read_before_it_was_cleared() {
    DefaultPreparedStatement ps = preparedStatement(ID1, specs("ck", "v"));
    DefaultPreparedStatement.ResultMetadata stale = ps.getResultMetadataSnapshot();
    ps.clearTrieLayout();

    assertThat(ps.cacheTrieLayout(stale, layout(2))).isFalse();
    assertThat(ps.getResultMetadataSnapshot().getTrieLayout()).isNull();
    assertThat(ps.getResultMetadataSnapshot().getResultMetadataId()).isEqualTo(ID1);
  }

  @Test
  public void should_not_replace_result_metadata_with_stale_snapshot() {
    DefaultPreparedStatement ps = preparedStatement(ID1, specs("ck", "v"));
    DefaultPreparedStatement.ResultMetadata stale = ps.getResultMetadataSnapshot();
    ps.clearTrieLayout();

    assertThat(
            ps.compareAndSetResultMetadata(
                stale, ID2, definitions(specs("ck", "v", "w")), layout(3)))
        .isFalse();
    DefaultPreparedStatement.ResultMetadata current = ps.getResultMetadataSnapshot();
    assertThat(current.getResultMetadataId()).isEqualTo(ID1);
    assertThat(current.getTrieLayout()).isNull();

    assertThat(
            ps.compareAndSetResultMetadata(
                current, ID2, definitions(specs("ck", "v", "w")), layout(3)))
        .isTrue();
    DefaultPreparedStatement.ResultMetadata updated = ps.getResultMetadataSnapshot();
    assertThat(updated.getResultMetadataId()).isEqualTo(ID2);
    assertThat(updated.getTrieLayout()).isEqualTo(layout(3));
  }
}
