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
import static com.datastax.oss.driver.Assertions.assertThatStage;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.datastax.oss.driver.api.core.AllNodesFailedException;
import com.datastax.oss.driver.api.core.CqlIdentifier;
import com.datastax.oss.driver.api.core.DefaultProtocolVersion;
import com.datastax.oss.driver.api.core.DriverTimeoutException;
import com.datastax.oss.driver.api.core.NoNodeAvailableException;
import com.datastax.oss.driver.api.core.NodeUnavailableException;
import com.datastax.oss.driver.api.core.config.DefaultDriverOption;
import com.datastax.oss.driver.api.core.cql.AsyncResultSet;
import com.datastax.oss.driver.api.core.cql.BoundStatement;
import com.datastax.oss.driver.api.core.cql.ColumnDefinition;
import com.datastax.oss.driver.api.core.cql.ColumnDefinitions;
import com.datastax.oss.driver.api.core.cql.ExecutionInfo;
import com.datastax.oss.driver.api.core.cql.PreparedStatement;
import com.datastax.oss.driver.api.core.cql.Row;
import com.datastax.oss.driver.api.core.cql.Statement;
import com.datastax.oss.driver.api.core.metadata.Node;
import com.datastax.oss.driver.api.core.type.codec.registry.CodecRegistry;
import com.datastax.oss.driver.internal.core.channel.DriverChannel;
import com.datastax.oss.driver.internal.core.channel.ResponseCallback;
import com.datastax.oss.driver.internal.core.session.RepreparePayload;
import com.datastax.oss.driver.internal.core.trie.ByteComparableCodec;
import com.datastax.oss.driver.internal.core.trie.OnDiskTrieImmediateWriter;
import com.datastax.oss.driver.internal.core.trie.TrieLayoutDescriptor;
import com.datastax.oss.driver.internal.core.trie.TrieRows;
import com.datastax.oss.driver.internal.core.util.concurrent.CapturingTimer.CapturedTimeout;
import com.datastax.oss.protocol.internal.Message;
import com.datastax.oss.protocol.internal.ProtocolConstants;
import com.datastax.oss.protocol.internal.request.Execute;
import com.datastax.oss.protocol.internal.request.Prepare;
import com.datastax.oss.protocol.internal.response.error.Unprepared;
import com.datastax.oss.protocol.internal.response.result.ColumnSpec;
import com.datastax.oss.protocol.internal.response.result.Prepared;
import com.datastax.oss.protocol.internal.response.result.RawType;
import com.datastax.oss.protocol.internal.response.result.RowsMetadata;
import com.datastax.oss.protocol.internal.response.result.SetKeyspace;
import com.datastax.oss.protocol.internal.util.Bytes;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import org.junit.Test;
import org.mockito.ArgumentCaptor;

public class CqlRequestHandlerTest extends CqlRequestHandlerTestBase {

  @Test
  public void should_complete_result_if_first_node_replies_immediately() {
    try (RequestHandlerTestHarness harness =
        RequestHandlerTestHarness.builder()
            .withResponse(node1, defaultFrameOf(singleRow()))
            .build()) {

      CompletionStage<AsyncResultSet> resultSetFuture =
          new CqlRequestHandler(
                  UNDEFINED_IDEMPOTENCE_STATEMENT,
                  harness.getSession(),
                  harness.getContext(),
                  "test")
              .handle();

      assertThatStage(resultSetFuture)
          .isSuccess(
              resultSet -> {
                Iterator<Row> rows = resultSet.currentPage().iterator();
                assertThat(rows.hasNext()).isTrue();
                assertThat(rows.next().getString("message")).isEqualTo("hello, world");

                ExecutionInfo executionInfo = resultSet.getExecutionInfo();
                assertThat(executionInfo.getCoordinator()).isEqualTo(node1);
                assertThat(executionInfo.getErrors()).isEmpty();
                assertThat(executionInfo.getIncomingPayload()).isEmpty();
                assertThat(executionInfo.getPagingState()).isNull();
                assertThat(executionInfo.getSpeculativeExecutionCount()).isEqualTo(0);
                assertThat(executionInfo.getSuccessfulExecutionIndex()).isEqualTo(0);
                assertThat(executionInfo.getWarnings()).isEmpty();
              });
    }
  }

  @Test
  public void should_fail_if_no_node_available() {
    try (RequestHandlerTestHarness harness =
        RequestHandlerTestHarness.builder()
            // Mock no responses => this will produce an empty query plan
            .build()) {

      CompletionStage<AsyncResultSet> resultSetFuture =
          new CqlRequestHandler(
                  UNDEFINED_IDEMPOTENCE_STATEMENT,
                  harness.getSession(),
                  harness.getContext(),
                  "test")
              .handle();

      assertThatStage(resultSetFuture)
          .isFailed(error -> assertThat(error).isInstanceOf(NoNodeAvailableException.class));
    }
  }

  @Test
  public void should_fail_if_nodes_unavailable() {
    RequestHandlerTestHarness.Builder harnessBuilder = RequestHandlerTestHarness.builder();
    try (RequestHandlerTestHarness harness =
        harnessBuilder.withEmptyPool(node1).withEmptyPool(node2).build()) {
      CompletionStage<AsyncResultSet> resultSetFuture =
          new CqlRequestHandler(
                  UNDEFINED_IDEMPOTENCE_STATEMENT,
                  harness.getSession(),
                  harness.getContext(),
                  "test")
              .handle();
      assertThatStage(resultSetFuture)
          .isFailed(
              error -> {
                assertThat(error).isInstanceOf(AllNodesFailedException.class);
                Map<Node, List<Throwable>> allErrors =
                    ((AllNodesFailedException) error).getAllErrors();
                assertThat(allErrors).hasSize(2);
                assertThat(allErrors)
                    .hasEntrySatisfying(
                        node1,
                        nodeErrors ->
                            assertThat(nodeErrors)
                                .singleElement()
                                .isInstanceOf(NodeUnavailableException.class));
                assertThat(allErrors)
                    .hasEntrySatisfying(
                        node2,
                        nodeErrors ->
                            assertThat(nodeErrors)
                                .singleElement()
                                .isInstanceOf(NodeUnavailableException.class));
              });
    }
  }

  @Test
  public void should_time_out_if_first_node_takes_too_long_to_respond() throws Exception {
    RequestHandlerTestHarness.Builder harnessBuilder = RequestHandlerTestHarness.builder();
    PoolBehavior node1Behavior = harnessBuilder.customBehavior(node1);
    node1Behavior.setWriteSuccess();

    try (RequestHandlerTestHarness harness = harnessBuilder.build()) {

      CompletionStage<AsyncResultSet> resultSetFuture =
          new CqlRequestHandler(
                  UNDEFINED_IDEMPOTENCE_STATEMENT,
                  harness.getSession(),
                  harness.getContext(),
                  "test")
              .handle();

      // First scheduled task is the timeout, run it before node1 has responded
      CapturedTimeout requestTimeout = harness.nextScheduledTimeout();
      Duration configuredTimeoutDuration =
          harness
              .getContext()
              .getConfig()
              .getDefaultProfile()
              .getDuration(DefaultDriverOption.REQUEST_TIMEOUT);
      assertThat(requestTimeout.getDelay(TimeUnit.NANOSECONDS))
          .isEqualTo(configuredTimeoutDuration.toNanos());
      requestTimeout.task().run(requestTimeout);

      assertThatStage(resultSetFuture)
          .isFailed(t -> assertThat(t).isInstanceOf(DriverTimeoutException.class));
    }
  }

  @Test
  public void should_switch_keyspace_on_session_after_successful_use_statement() {
    try (RequestHandlerTestHarness harness =
        RequestHandlerTestHarness.builder()
            .withResponse(node1, defaultFrameOf(new SetKeyspace("newKeyspace")))
            .build()) {

      CompletionStage<AsyncResultSet> resultSetFuture =
          new CqlRequestHandler(
                  UNDEFINED_IDEMPOTENCE_STATEMENT,
                  harness.getSession(),
                  harness.getContext(),
                  "test")
              .handle();

      assertThatStage(resultSetFuture)
          .isSuccess(
              resultSet ->
                  verify(harness.getSession())
                      .setKeyspace(CqlIdentifier.fromInternal("newKeyspace")));
    }
  }

  @Test
  public void should_reprepare_on_the_fly_if_not_prepared() throws InterruptedException {
    ByteBuffer mockId = Bytes.fromHexString("0xffff");

    PreparedStatement preparedStatement = mock(PreparedStatement.class);
    when(preparedStatement.getId()).thenReturn(mockId);
    ColumnDefinitions columnDefinitions = mock(ColumnDefinitions.class);
    when(columnDefinitions.size()).thenReturn(0);
    when(preparedStatement.getResultSetDefinitions()).thenReturn(columnDefinitions);
    BoundStatement boundStatement = mock(BoundStatement.class);
    when(boundStatement.getPreparedStatement()).thenReturn(preparedStatement);
    when(boundStatement.getValues()).thenReturn(Collections.emptyList());
    when(boundStatement.getNowInSeconds()).thenReturn(Statement.NO_NOW_IN_SECONDS);

    RequestHandlerTestHarness.Builder harnessBuilder = RequestHandlerTestHarness.builder();
    // For the first attempt that gets the UNPREPARED response
    PoolBehavior node1Behavior = harnessBuilder.customBehavior(node1);
    // For the second attempt that succeeds
    harnessBuilder.withResponse(node1, defaultFrameOf(singleRow()));

    try (RequestHandlerTestHarness harness = harnessBuilder.build()) {

      // The handler will look for the info to reprepare in the session's cache, put it there
      ConcurrentMap<ByteBuffer, RepreparePayload> repreparePayloads = new ConcurrentHashMap<>();
      repreparePayloads.put(
          mockId, new RepreparePayload(mockId, "mock query", null, Collections.emptyMap()));
      when(harness.getSession().getRepreparePayloads()).thenReturn(repreparePayloads);

      CompletionStage<AsyncResultSet> resultSetFuture =
          new CqlRequestHandler(boundStatement, harness.getSession(), harness.getContext(), "test")
              .handle();

      // Before we proceed, mock the PREPARE exchange that will occur as soon as we complete the
      // first response.
      node1Behavior.mockFollowupRequest(
          Prepare.class, defaultFrameOf(new Prepared(Bytes.getArray(mockId), null, null, null)));

      node1Behavior.setWriteSuccess();
      node1Behavior.setResponseSuccess(
          defaultFrameOf(new Unprepared("mock message", Bytes.getArray(mockId))));

      // Should now re-prepare, re-execute and succeed.
      assertThatStage(resultSetFuture).isSuccess();
    }
  }

  @Test
  public void should_emit_trie_rows_in_row_order() {
    try (RequestHandlerTestHarness harness =
        RequestHandlerTestHarness.builder()
            .withResponse(node1, defaultFrameOf(trieRowsWithRowOrder()))
            .build()) {
      when(harness.getChannel(node1).isTrieFormatEnabled()).thenReturn(true);

      CompletionStage<AsyncResultSet> resultSetFuture =
          new CqlRequestHandler(
                  UNDEFINED_IDEMPOTENCE_STATEMENT,
                  harness.getSession(),
                  harness.getContext(),
                  "test")
              .handle();

      assertThatStage(resultSetFuture)
          .isSuccess(
              resultSet -> {
                List<Integer> cks = new ArrayList<>();
                for (Row row : resultSet.currentPage()) {
                  cks.add(row.getBytesUnsafe("ck").getInt(0));
                }
                assertThat(cks).containsExactly(2, 0, 1);
              });
    }
  }

  @Test
  public void should_skip_metadata_once_trie_layout_is_cached_and_refresh_it_on_metadata_change() {
    ByteBuffer id1 = Bytes.fromHexString("0x0101");
    ByteBuffer id2 = Bytes.fromHexString("0x0202");
    DefaultPreparedStatement ps = preparedStatement(id1, specs("ck", "v"));
    BoundStatement bound = ps.bind();

    // SELECT ck, v: the first EXECUTE asks for metadata and caches the layout.
    Execute first =
        execute(
            bound,
            true,
            trieRows(new RowsMetadata(specs("ck", "v"), null, null, null), layout(2)),
            resultSet -> assertThat(values(resultSet)).containsExactly(1, 10));
    assertThat(first.options.skipMetadata).isFalse();
    assertThat(first.resultMetadataId).isEqualTo(Bytes.getArray(id1));

    // The next one skips metadata and decodes TRIE_ROWS without a layout from the cache.
    Execute second =
        execute(
            bound,
            true,
            trieRows(new RowsMetadata(2, null, null, null), null),
            resultSet -> assertThat(values(resultSet)).containsExactly(1, 10));
    assertThat(second.options.skipMetadata).isTrue();

    // A schema change returns new metadata and layout, which replace the cached ones.
    Execute third =
        execute(
            bound,
            true,
            trieRows(
                new RowsMetadata(specs("ck", "v", "w"), null, null, Bytes.getArray(id2)),
                layout(3)),
            resultSet -> assertThat(values(resultSet)).containsExactly(1, 10, 100));
    assertThat(third.options.skipMetadata).isTrue();
    assertThat(third.resultMetadataId).isEqualTo(Bytes.getArray(id1));

    Execute fourth =
        execute(
            bound,
            true,
            trieRows(new RowsMetadata(3, null, null, null), null),
            resultSet -> assertThat(values(resultSet)).containsExactly(1, 10, 100));
    assertThat(fourth.options.skipMetadata).isTrue();
    assertThat(fourth.resultMetadataId).isEqualTo(Bytes.getArray(id2));
  }

  @Test
  public void should_skip_metadata_without_trie_format() {
    DefaultPreparedStatement ps =
        preparedStatement(Bytes.fromHexString("0x0101"), specs("message"));
    Execute sent = execute(ps.bind(), false, singleRow(), resultSet -> {});
    assertThat(sent.options.skipMetadata).isTrue();
  }

  @Test
  public void should_fail_trie_rows_without_metadata_when_no_layout_is_cached() {
    BoundStatement bound =
        preparedStatement(Bytes.fromHexString("0x0101"), specs("ck", "v")).bind();
    try (RequestHandlerTestHarness harness =
        RequestHandlerTestHarness.builder()
            .withResponse(
                node1, defaultFrameOf(trieRows(new RowsMetadata(2, null, null, null), null)))
            .build()) {
      when(harness.getChannel(node1).isTrieFormatEnabled()).thenReturn(true);

      CompletionStage<AsyncResultSet> resultSetFuture =
          new CqlRequestHandler(bound, harness.getSession(), harness.getContext(), "test").handle();

      assertThatStage(resultSetFuture)
          .isFailed(
              error ->
                  assertThat(error)
                      .isInstanceOf(IllegalStateException.class)
                      .hasMessageContaining("no layout is cached"));
    }
  }

  @Test
  public void should_decode_trie_rows_without_metadata_with_the_metadata_sent_in_the_request() {
    DefaultPreparedStatement ps =
        preparedStatement(Bytes.fromHexString("0x0101"), specs("ck", "v"));
    ps.cacheTrieLayout(ps.getResultMetadataSnapshot(), layout(2));
    RequestHandlerTestHarness.Builder harnessBuilder = RequestHandlerTestHarness.builder();
    PoolBehavior node1Behavior = harnessBuilder.customBehavior(node1);
    try (RequestHandlerTestHarness harness = harnessBuilder.build()) {
      when(node1Behavior.getChannel().isTrieFormatEnabled()).thenReturn(true);

      CompletionStage<AsyncResultSet> resultSetFuture =
          new CqlRequestHandler(ps.bind(), harness.getSession(), harness.getContext(), "test")
              .handle();

      // Another execution changes the result metadata while this one is in flight.
      ps.setResultMetadata(
          Bytes.fromHexString("0x0202"), definitions(specs("ck", "v", "w")), layout(3));
      node1Behavior.setWriteSuccess();
      node1Behavior.setResponseSuccess(
          defaultFrameOf(trieRows(new RowsMetadata(2, null, null, null), null)));

      assertThatStage(resultSetFuture)
          .isSuccess(resultSet -> assertThat(values(resultSet)).containsExactly(1, 10));
    }
  }

  @Test
  public void should_request_trie_layout_again_after_repreparing() {
    DefaultPreparedStatement ps =
        preparedStatement(Bytes.fromHexString("0x0101"), specs("ck", "v"));
    ps.cacheTrieLayout(ps.getResultMetadataSnapshot(), layout(2));
    RequestHandlerTestHarness.Builder harnessBuilder = RequestHandlerTestHarness.builder();
    PoolBehavior unprepared = harnessBuilder.customBehavior(node1);
    PoolBehavior retry = harnessBuilder.customBehavior(node1);
    retry.setWriteSuccess();
    retry.setResponseSuccess(
        defaultFrameOf(trieRows(new RowsMetadata(specs("ck", "v"), null, null, null), layout(2))));
    try (RequestHandlerTestHarness harness = harnessBuilder.build()) {
      when(unprepared.getChannel().isTrieFormatEnabled()).thenReturn(true);
      when(retry.getChannel().isTrieFormatEnabled()).thenReturn(true);
      ConcurrentMap<ByteBuffer, RepreparePayload> repreparePayloads = new ConcurrentHashMap<>();
      repreparePayloads.put(ps.getId(), ps.getRepreparePayload());
      when(harness.getSession().getRepreparePayloads()).thenReturn(repreparePayloads);

      CompletionStage<AsyncResultSet> resultSetFuture =
          new CqlRequestHandler(ps.bind(), harness.getSession(), harness.getContext(), "test")
              .handle();

      unprepared.mockFollowupRequest(
          Prepare.class,
          defaultFrameOf(new Prepared(Bytes.getArray(ps.getId()), null, null, null)));
      unprepared.setWriteSuccess();
      unprepared.setResponseSuccess(
          defaultFrameOf(new Unprepared("mock message", Bytes.getArray(ps.getId()))));

      assertThatStage(resultSetFuture)
          .isSuccess(resultSet -> assertThat(values(resultSet)).containsExactly(1, 10));
      ArgumentCaptor<Message> first = ArgumentCaptor.forClass(Message.class);
      verify(unprepared.getChannel(), times(2))
          .write(first.capture(), anyBoolean(), anyMap(), any(ResponseCallback.class));
      assertThat(((Execute) first.getAllValues().get(0)).options.skipMetadata).isTrue();
      ArgumentCaptor<Message> second = ArgumentCaptor.forClass(Message.class);
      verify(retry.getChannel())
          .write(second.capture(), anyBoolean(), anyMap(), any(ResponseCallback.class));
      assertThat(((Execute) second.getValue()).options.skipMetadata).isFalse();
    }
  }

  @Test
  public void should_fail_trie_rows_without_metadata_for_simple_statement() {
    try (RequestHandlerTestHarness harness =
        RequestHandlerTestHarness.builder()
            .withResponse(
                node1, defaultFrameOf(trieRows(new RowsMetadata(2, null, null, null), null)))
            .build()) {
      when(harness.getChannel(node1).isTrieFormatEnabled()).thenReturn(true);

      CompletionStage<AsyncResultSet> resultSetFuture =
          new CqlRequestHandler(
                  UNDEFINED_IDEMPOTENCE_STATEMENT,
                  harness.getSession(),
                  harness.getContext(),
                  "test")
              .handle();

      assertThatStage(resultSetFuture)
          .isFailed(
              error ->
                  assertThat(error)
                      .isInstanceOf(IllegalStateException.class)
                      .hasMessageContaining("no layout is cached"));
    }
  }

  @Test
  public void should_fail_trie_rows_on_connection_without_trie_format() {
    try (RequestHandlerTestHarness harness =
        RequestHandlerTestHarness.builder()
            .withResponse(
                node1,
                defaultFrameOf(
                    trieRows(new RowsMetadata(specs("ck", "v"), null, null, null), layout(2))))
            .build()) {
      when(harness.getChannel(node1).isTrieFormatEnabled()).thenReturn(false);

      CompletionStage<AsyncResultSet> resultSetFuture =
          new CqlRequestHandler(
                  UNDEFINED_IDEMPOTENCE_STATEMENT,
                  harness.getSession(),
                  harness.getContext(),
                  "test")
              .handle();

      assertThatStage(resultSetFuture)
          .isFailed(
              error ->
                  assertThat(error)
                      .isInstanceOf(IllegalStateException.class)
                      .hasMessageContaining("did not negotiate TRIE_FORMAT"));
    }
  }

  /** Executes {@code statement} against a node answering {@code response}, returns the EXECUTE. */
  private Execute execute(
      BoundStatement statement,
      boolean trieFormatEnabled,
      Message response,
      Consumer<AsyncResultSet> resultCheck) {
    try (RequestHandlerTestHarness harness =
        RequestHandlerTestHarness.builder().withResponse(node1, defaultFrameOf(response)).build()) {
      DriverChannel channel = harness.getChannel(node1);
      when(channel.isTrieFormatEnabled()).thenReturn(trieFormatEnabled);

      CompletionStage<AsyncResultSet> resultSetFuture =
          new CqlRequestHandler(statement, harness.getSession(), harness.getContext(), "test")
              .handle();

      assertThatStage(resultSetFuture).isSuccess(resultCheck::accept);
      ArgumentCaptor<Message> sent = ArgumentCaptor.forClass(Message.class);
      verify(channel).write(sent.capture(), anyBoolean(), anyMap(), any(ResponseCallback.class));
      return (Execute) sent.getValue();
    }
  }

  static DefaultPreparedStatement preparedStatement(
      ByteBuffer resultMetadataId, List<ColumnSpec> resultSpecs) {
    return new DefaultPreparedStatement(
        Bytes.fromHexString("0xffff"),
        "SELECT ...",
        EmptyColumnDefinitions.INSTANCE,
        Collections.emptyList(),
        resultMetadataId,
        definitions(resultSpecs),
        null,
        Collections.emptyMap(),
        null,
        null,
        null,
        null,
        null,
        Collections.emptyMap(),
        null,
        null,
        null,
        5000,
        null,
        null,
        false,
        CodecRegistry.DEFAULT,
        DefaultProtocolVersion.V5);
  }

  static ColumnDefinitions definitions(List<ColumnSpec> specs) {
    List<ColumnDefinition> definitions = new ArrayList<>();
    for (ColumnSpec spec : specs) {
      definitions.add(new DefaultColumnDefinition(spec, null));
    }
    return DefaultColumnDefinitions.valueOf(definitions);
  }

  static List<ColumnSpec> specs(String... names) {
    RawType intType = RawType.PRIMITIVES.get(ProtocolConstants.DataType.INT);
    List<ColumnSpec> specs = new ArrayList<>();
    for (int i = 0; i < names.length; i++) {
      specs.add(new ColumnSpec("ks", "table", names[i], i, intType));
    }
    return specs;
  }

  private static List<Integer> values(AsyncResultSet resultSet) {
    Row row = resultSet.one();
    assertThat(resultSet.remaining()).isZero();
    List<Integer> values = new ArrayList<>();
    for (int i = 0; i < resultSet.getColumnDefinitions().size(); i++) {
      values.add(row.getBytesUnsafe(i).getInt(0));
    }
    return values;
  }

  /** Layout of {@code SELECT ck, v} or {@code SELECT ck, v, w} on {@code (pk, ck, v, w)}. */
  static TrieLayoutDescriptor layout(int columns) {
    RawType intType = RawType.PRIMITIVES.get(ProtocolConstants.DataType.INT);
    List<TrieLayoutDescriptor.ProjectionSlot> slots = new ArrayList<>();
    slots.add(
        new TrieLayoutDescriptor.ProjectionSlot(
            TrieLayoutDescriptor.SOURCE_CK_COMP, 0, TrieLayoutDescriptor.COMPLEX_NONE, null));
    for (int i = 1; i < columns; i++) {
      slots.add(
          new TrieLayoutDescriptor.ProjectionSlot(
              TrieLayoutDescriptor.SOURCE_REGULAR_SIMPLE,
              -1,
              TrieLayoutDescriptor.COMPLEX_NONE,
              null));
    }
    return new TrieLayoutDescriptor(
        TrieLayoutDescriptor.PARTITIONER_MURMUR3,
        Collections.singletonList(intType),
        Collections.singletonList(new TrieLayoutDescriptor.ClusteringComponent(intType, false)),
        slots);
  }

  /** Single partition with row {@code ck = 1, v = 10, w = 100} (regular trie columns 0 and 1). */
  private static TrieRows trieRows(RowsMetadata metadata, TrieLayoutDescriptor layout) {
    RawType intType = RawType.PRIMITIVES.get(ProtocolConstants.DataType.INT);
    byte[] ckKey =
        ByteComparableCodec.encodeClustering(
            Collections.singletonList(new TrieLayoutDescriptor.ClusteringComponent(intType, false)),
            Collections.singletonList(ByteBuffer.allocate(4).putInt(0, 1)));
    List<OnDiskTrieImmediateWriter.Entry> live = new ArrayList<>();
    live.add(new OnDiskTrieImmediateWriter.Entry(new byte[0], new byte[] {6}));
    live.add(new OnDiskTrieImmediateWriter.Entry(ckKey, new byte[] {8}));
    for (int col = 0; col < 2; col++) {
      byte[] cell = ByteBuffer.allocate(7).put((byte) 9).put((byte) 0).put((byte) 0).array();
      ByteBuffer.wrap(cell).putInt(3, col == 0 ? 10 : 100);
      byte[] key = Arrays.copyOf(ckKey, ckKey.length + 1);
      key[ckKey.length] = ByteComparableCodec.encodeUnsignedVarInt(col)[0];
      live.add(new OnDiskTrieImmediateWriter.Entry(key, cell));
    }
    byte[] trieBytes = OnDiskTrieImmediateWriter.writeDeletionAware(live, Collections.emptyList());
    TrieRows.Segment segment =
        new TrieRows.Segment(
            TrieRows.SEGMENT_FLAG_SINGLE_PARTITION,
            1,
            ByteBuffer.allocate(4).putInt(0, 7),
            trieBytes,
            null);
    return new TrieRows(metadata, layout, Collections.singletonList(segment));
  }

  // Single partition with clustering rows ck = 0, 1, 2, emitted as 2, 0, 1.
  private static TrieRows trieRowsWithRowOrder() {
    RawType intType = RawType.PRIMITIVES.get(ProtocolConstants.DataType.INT);
    TrieLayoutDescriptor layout =
        new TrieLayoutDescriptor(
            TrieLayoutDescriptor.PARTITIONER_MURMUR3,
            Collections.singletonList(intType),
            Collections.singletonList(new TrieLayoutDescriptor.ClusteringComponent(intType, false)),
            Collections.singletonList(
                new TrieLayoutDescriptor.ProjectionSlot(
                    TrieLayoutDescriptor.SOURCE_CK_COMP,
                    0,
                    TrieLayoutDescriptor.COMPLEX_NONE,
                    null)));
    List<OnDiskTrieImmediateWriter.Entry> live = new ArrayList<>();
    live.add(new OnDiskTrieImmediateWriter.Entry(new byte[0], new byte[] {6}));
    for (int ck = 0; ck < 3; ck++) {
      byte[] ckKey =
          ByteComparableCodec.encodeClustering(
              layout.clusteringComponents,
              Collections.singletonList(ByteBuffer.allocate(4).putInt(0, ck)));
      live.add(new OnDiskTrieImmediateWriter.Entry(ckKey, new byte[] {8}));
    }
    byte[] trieBytes = OnDiskTrieImmediateWriter.writeDeletionAware(live, Collections.emptyList());
    TrieRows.Segment segment =
        new TrieRows.Segment(
            (byte) (TrieRows.SEGMENT_FLAG_SINGLE_PARTITION | TrieRows.SEGMENT_FLAG_HAS_ROW_ORDER),
            3,
            ByteBuffer.allocate(4).putInt(0, 7),
            trieBytes,
            new int[] {2, 0, 1});
    RowsMetadata metadata =
        new RowsMetadata(
            Collections.singletonList(new ColumnSpec("ks", "table", "ck", 0, intType)),
            null,
            null,
            null);
    return new TrieRows(metadata, layout, Collections.singletonList(segment));
  }
}
