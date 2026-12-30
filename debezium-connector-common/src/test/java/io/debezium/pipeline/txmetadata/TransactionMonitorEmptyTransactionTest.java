/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.pipeline.txmetadata;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.tuple;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.lenient;

import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.source.SourceRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import io.debezium.config.CommonConnectorConfig;
import io.debezium.config.Configuration;
import io.debezium.data.Envelope;
import io.debezium.pipeline.source.spi.EventMetadataProvider;
import io.debezium.pipeline.spi.OffsetContext;
import io.debezium.pipeline.spi.Partition;
import io.debezium.pipeline.txmetadata.spi.TransactionMetadataFactory;
import io.debezium.relational.TableId;
import io.debezium.schema.SchemaNameAdjuster;

/**
 * Acceptance tests for omitting transaction metadata events of transactions without captured changes.
 *
 * <p>Contract assumed by these tests (rename freely once agreed on the issue):
 * <ul>
 *   <li>{@code CommonConnectorConfig#shouldSkipEmptyTransactionMetadata()} reports the new option,
 *       {@code false} by default so the current behavior is kept</li>
 *   <li>with the option enabled, a transaction emits BEGIN right before its first data event and END only
 *       if at least one data event was emitted</li>
 * </ul>
 */
@ExtendWith(MockitoExtension.class)
public class TransactionMonitorEmptyTransactionTest {

    private static final String TOPIC_NAME = "server.transaction";
    private static final TableId TABLE_A = new TableId("db", null, "a");
    private static final TableId TABLE_B = new TableId("db", null, "b");
    private static final Schema VALUE_SCHEMA = SchemaBuilder.struct()
            .field(Envelope.FieldName.TRANSACTION, TransactionMonitor.TRANSACTION_BLOCK_SCHEMA)
            .build();

    @Mock
    private CommonConnectorConfig connectorConfig;

    @Mock
    private EventMetadataProvider eventMetadataProvider;

    @Mock
    private TransactionMetadataFactory transactionMetadataFactory;

    @Mock
    private Partition partition;

    @Mock
    private OffsetContext offsetContext;

    private List<SourceRecord> sentRecords;
    private TransactionMonitor monitor;
    private TransactionContext transactionContext;
    private long clock;

    @BeforeEach
    public void beforeEach() {
        sentRecords = new ArrayList<>();
        transactionContext = new TransactionContext();
        clock = 1_000;
        lenient().when(connectorConfig.getTransactionMetadataFactory()).thenReturn(transactionMetadataFactory);
        lenient().when(transactionMetadataFactory.getTransactionStructMaker()).thenReturn(new DefaultTransactionStructMaker(Configuration.empty()));
        lenient().when(connectorConfig.shouldProvideTransactionMetadata()).thenReturn(true);
        lenient().when(partition.getSourcePartition()).thenReturn(Map.of());
        lenient().when(offsetContext.getOffset()).thenReturn(Map.of());
        lenient().when(offsetContext.getTransactionContext()).thenAnswer(invocation -> transactionContext);
        monitor = new TransactionMonitor(connectorConfig, eventMetadataProvider, SchemaNameAdjuster.NO_OP, sentRecords::add, TOPIC_NAME);
    }

    @Test
    public void shouldNotEmitAnythingForTransactionWithoutDataEvents() throws Exception {
        skipEmptyTransactions(true);

        start("tx-1");
        assertThat(sentRecords).as("BEGIN is deferred until the first data event").isEmpty();

        commit();
        assertThat(sentRecords).as("Neither BEGIN nor END is emitted for an empty transaction").isEmpty();
        assertThat(transactionContext.isTransactionInProgress()).isFalse();
    }

    @Test
    public void shouldEmitBeginRightBeforeFirstDataEventAndEndAfterCommit() throws Exception {
        skipEmptyTransactions(true);

        start("tx-1");
        assertThat(sentRecords).isEmpty();

        final Struct first = dataEvent("tx-1", TABLE_A);
        assertThat(sentRecords).hasSize(1);
        assertStatus(sentRecords.get(0), TransactionStatus.BEGIN, "tx-1");
        assertTransactionBlock(first, "tx-1", 1, 1);

        final Struct second = dataEvent("tx-1", TABLE_B);
        assertThat(sentRecords).as("BEGIN is emitted only once per transaction").hasSize(1);
        assertTransactionBlock(second, "tx-1", 2, 1);

        commit();
        assertThat(sentRecords).hasSize(2);
        assertEnd(sentRecords.get(1), "tx-1", 2, tuple("db.a", 1L), tuple("db.b", 1L));
    }

    @Test
    public void shouldOnlyEmitTransactionsWithDataWhenEmptyAndNonEmptyTransactionsAlternate() throws Exception {
        skipEmptyTransactions(true);

        start("tx-1");
        commit();

        start("tx-2");
        dataEvent("tx-2", TABLE_A);
        commit();

        start("tx-3");
        commit();

        assertThat(sentRecords).hasSize(2);
        assertStatus(sentRecords.get(0), TransactionStatus.BEGIN, "tx-2");
        assertEnd(sentRecords.get(1), "tx-2", 1, tuple("db.a", 1L));
    }

    @Test
    public void shouldNotEmitEndForTransactionRestoredFromOffsetsWithoutEvents() throws Exception {
        skipEmptyTransactions(true);

        // Offsets stored in the middle of an empty transaction, e.g. by a heartbeat
        transactionContext = restoredContext("tx-1");

        // The connector replays the start of the restored transaction after the restart
        start("tx-1");
        commit();

        assertThat(sentRecords).as("A restored transaction without events stays silent").isEmpty();
        assertThat(transactionContext.isTransactionInProgress()).isFalse();
    }

    @Test
    public void shouldContinueTransactionRestoredFromOffsetsWithEventsWithoutDuplicateBegin() throws Exception {
        skipEmptyTransactions(true);

        // Offsets stored after two events of tx-1 for table a, so BEGIN was already emitted before the restart
        transactionContext = restoredContext("tx-1", TABLE_A, TABLE_A);

        start("tx-1");
        final Struct value = dataEvent("tx-1", TABLE_B);
        assertThat(sentRecords).as("No BEGIN is emitted again for a transaction that already had events").isEmpty();
        assertTransactionBlock(value, "tx-1", 3, 1);

        commit();
        assertThat(sentRecords).hasSize(1);
        assertEnd(sentRecords.get(0), "tx-1", 3, tuple("db.a", 2L), tuple("db.b", 1L));
    }

    @Test
    public void shouldNotEmitEndWhenEmptyTransactionIsImplicitlyFollowedByAnotherTransaction() throws Exception {
        skipEmptyTransactions(true);

        // A data event of another transaction arrives while tx-1 is open without events
        start("tx-1");
        dataEvent("tx-2", TABLE_A);
        commit();

        assertThat(sentRecords).hasSize(2);
        assertStatus(sentRecords.get(0), TransactionStatus.BEGIN, "tx-2");
        assertEnd(sentRecords.get(1), "tx-2", 1, tuple("db.a", 1L));
    }

    @Test
    public void shouldNotEmitEndWhenEmptyTransactionIsImplicitlyCommittedByEventWithoutTransaction() throws Exception {
        skipEmptyTransactions(true);

        start("tx-1");
        dataEvent(null, TABLE_A);

        assertThat(sentRecords).as("The implicit commit of an empty transaction emits no END").isEmpty();
        assertThat(transactionContext.isTransactionInProgress()).isFalse();
    }

    @Test
    public void shouldStillEmitEmptyTransactionsWhenOptionIsDisabled() throws Exception {
        skipEmptyTransactions(false);

        start("tx-1");
        assertThat(sentRecords).as("BEGIN is emitted immediately as before").hasSize(1);
        assertStatus(sentRecords.get(0), TransactionStatus.BEGIN, "tx-1");

        commit();
        assertThat(sentRecords).hasSize(2);
        assertEnd(sentRecords.get(1), "tx-1", 0);
    }

    private void skipEmptyTransactions(boolean skip) {
        lenient().when(connectorConfig.shouldSkipEmptyTransactionMetadata()).thenReturn(skip);
    }

    private void start(String txId) throws InterruptedException {
        monitor.transactionStartedEvent(partition, new DefaultTransactionInfo(txId), offsetContext, Instant.ofEpochMilli(clock++));
    }

    private void commit() throws InterruptedException {
        monitor.transactionCommittedEvent(partition, offsetContext, Instant.ofEpochMilli(clock++));
    }

    private Struct dataEvent(String txId, TableId table) throws InterruptedException {
        final Struct value = new Struct(VALUE_SCHEMA);
        final Object key = new Object();
        lenient().when(eventMetadataProvider.getTransactionId(eq(table), any(), eq(key), eq(value))).thenReturn(txId);
        lenient().when(eventMetadataProvider.getTransactionInfo(eq(table), any(), eq(key), eq(value)))
                .thenReturn(txId == null ? null : new DefaultTransactionInfo(txId));
        lenient().when(eventMetadataProvider.getEventTimestamp(eq(table), any(), eq(key), eq(value))).thenReturn(Instant.ofEpochMilli(clock++));
        monitor.dataEvent(partition, table, offsetContext, key, value);
        return value;
    }

    private static TransactionContext restoredContext(String txId, TableId... events) {
        final TransactionContext beforeRestart = new TransactionContext();
        beforeRestart.beginTransaction(new DefaultTransactionInfo(txId));
        for (TableId table : events) {
            beforeRestart.event(table);
        }
        return TransactionContext.load(beforeRestart.store(new HashMap<>()));
    }

    private static void assertStatus(SourceRecord record, TransactionStatus status, String txId) {
        assertThat(record.topic()).isEqualTo(TOPIC_NAME);
        final Struct value = (Struct) record.value();
        assertThat(value.getString(TransactionStructMaker.DEBEZIUM_TRANSACTION_STATUS_KEY)).isEqualTo(status.name());
        assertThat(value.getString(TransactionStructMaker.DEBEZIUM_TRANSACTION_ID_KEY)).isEqualTo(txId);
    }

    private static void assertEnd(SourceRecord record, String txId, long eventCount, org.assertj.core.groups.Tuple... perCollection) {
        assertStatus(record, TransactionStatus.END, txId);
        final Struct value = (Struct) record.value();
        assertThat(value.getInt64(TransactionStructMaker.DEBEZIUM_TRANSACTION_EVENT_COUNT_KEY)).isEqualTo(eventCount);
        final List<Struct> dataCollections = value.getArray(TransactionStructMaker.DEBEZIUM_TRANSACTION_DATA_COLLECTIONS_KEY);
        assertThat(dataCollections)
                .extracting(
                        collection -> collection.getString(TransactionStructMaker.DEBEZIUM_TRANSACTION_COLLECTION_KEY),
                        collection -> collection.getInt64(TransactionStructMaker.DEBEZIUM_TRANSACTION_EVENT_COUNT_KEY))
                .containsExactlyInAnyOrder(perCollection);
    }

    private static void assertTransactionBlock(Struct value, String txId, long totalOrder, long dataCollectionOrder) {
        final Struct block = value.getStruct(Envelope.FieldName.TRANSACTION);
        assertThat(block).as("data event is enriched with the transaction block").isNotNull();
        assertThat(block.getString(TransactionStructMaker.DEBEZIUM_TRANSACTION_ID_KEY)).isEqualTo(txId);
        assertThat(block.getInt64(TransactionStructMaker.DEBEZIUM_TRANSACTION_TOTAL_ORDER_KEY)).isEqualTo(totalOrder);
        assertThat(block.getInt64(TransactionStructMaker.DEBEZIUM_TRANSACTION_DATA_COLLECTION_ORDER_KEY)).isEqualTo(dataCollectionOrder);
    }
}
