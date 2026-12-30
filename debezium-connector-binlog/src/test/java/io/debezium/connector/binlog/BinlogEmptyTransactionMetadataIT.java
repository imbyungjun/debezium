/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.binlog;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.file.Path;
import java.sql.SQLException;
import java.util.List;
import java.util.Map;

import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.source.SourceConnector;
import org.apache.kafka.connect.source.SourceRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.debezium.config.Configuration;
import io.debezium.connector.binlog.util.BinlogTestConnection;
import io.debezium.connector.binlog.util.TestHelper;
import io.debezium.connector.binlog.util.UniqueDatabase;
import io.debezium.jdbc.JdbcConnection;
import io.debezium.util.Collect;
import io.debezium.util.Testing;

/**
 * Acceptance tests for omitting transaction metadata events of transactions without captured changes,
 * against a real binlog. {@code products} is excluded and a second database is outside the include list.
 *
 * <p>The option key below is a placeholder until its name is agreed on the issue.
 */
public abstract class BinlogEmptyTransactionMetadataIT<C extends SourceConnector> extends AbstractBinlogConnectorIT<C> {

    static final String SKIP_EMPTY_TRANSACTION_METADATA = "transaction.metadata.skip.empty";

    private static final String PRODUCT_INSERT_STMT = "INSERT INTO products (name, description, weight) VALUES ('robot', 'Toy robot', 1.304)";
    private static final String CUSTOMER_INSERT_STMT_1 = "INSERT INTO customers (first_name, last_name, email) VALUES ('Nitin', 'Agarwal', 'test1@abc.com')";
    private static final String CUSTOMER_INSERT_STMT_2 = "INSERT INTO customers (first_name, last_name, email) VALUES ('Rajesh', 'Agarwal', 'test2@abc.com')";

    private static final Path SCHEMA_HISTORY_PATH = Testing.Files.createTestingPath("file-schema-history-empty-tx.txt").toAbsolutePath();

    private static final String SERVER_NAME = "tm_empty_test";
    private final UniqueDatabase DATABASE = TestHelper.getUniqueDatabase(SERVER_NAME, "transaction_metadata_test").withDbHistoryPath(SCHEMA_HISTORY_PATH);

    private String otherTable;

    @BeforeEach
    void beforeEach() {
        stopConnector();
        DATABASE.createAndInitialize();
        initializeConnectorTestFramework();
        Testing.Files.delete(SCHEMA_HISTORY_PATH);

        final String otherDatabase = DATABASE.getDatabaseName() + "_other";
        otherTable = otherDatabase + ".t";
        executeStatements(DATABASE.getDatabaseName(),
                "CREATE DATABASE IF NOT EXISTS " + otherDatabase,
                "CREATE TABLE IF NOT EXISTS " + otherTable + " (id INTEGER NOT NULL AUTO_INCREMENT PRIMARY KEY, v INTEGER)");
    }

    @AfterEach
    void afterEach() {
        try {
            stopConnector();
        }
        finally {
            Testing.Files.delete(SCHEMA_HISTORY_PATH);
        }
    }

    @Test
    public void shouldNotEmitTransactionMetadataForTransactionsWithoutCapturedChanges() throws Exception {
        startConnector(true);

        inTransaction(PRODUCT_INSERT_STMT);
        inTransaction("INSERT INTO " + otherTable + " (v) VALUES (1)");
        inTransaction(CUSTOMER_INSERT_STMT_1);

        // Only the last transaction captured a change: BEGIN + 1 change + END
        final List<SourceRecord> records = consumeRecordsByTopic(3).allRecordsInOrder();
        assertThat(records).hasSize(3);
        final String txId = assertBeginTransaction(records.get(0));
        assertDataEvent(records.get(1), "customers", txId);
        assertEndTransaction(records.get(2), txId, 1, Collect.hashMapOf(DATABASE.qualifiedTableName("customers"), 1));
        assertNoRecordsToConsume();
    }

    @Test
    public void shouldEmitTransactionMetadataForTransactionMixingCapturedAndNotCapturedChanges() throws Exception {
        startConnector(true);

        inTransaction(PRODUCT_INSERT_STMT, CUSTOMER_INSERT_STMT_1, "INSERT INTO " + otherTable + " (v) VALUES (2)", CUSTOMER_INSERT_STMT_2);

        // BEGIN + 2 customers changes + END; changes not captured are not counted
        final List<SourceRecord> records = consumeRecordsByTopic(4).allRecordsInOrder();
        assertThat(records).hasSize(4);
        final String txId = assertBeginTransaction(records.get(0));
        assertDataEvent(records.get(1), "customers", txId);
        assertDataEvent(records.get(2), "customers", txId);
        assertEndTransaction(records.get(3), txId, 2, Collect.hashMapOf(DATABASE.qualifiedTableName("customers"), 2));
        assertNoRecordsToConsume();
    }

    @Test
    public void shouldEmitEmptyTransactionsByDefault() throws Exception {
        startConnector(false);

        inTransaction(PRODUCT_INSERT_STMT);
        inTransaction(CUSTOMER_INSERT_STMT_1);

        // Current behavior: BEGIN + END with no events, then BEGIN + 1 change + END
        final List<SourceRecord> records = consumeRecordsByTopic(5).allRecordsInOrder();
        assertThat(records).hasSize(5);
        final String emptyTxId = assertBeginTransaction(records.get(0));
        assertEndTransaction(records.get(1), emptyTxId, 0, Map.of());
        final String txId = assertBeginTransaction(records.get(2));
        assertDataEvent(records.get(3), "customers", txId);
        assertEndTransaction(records.get(4), txId, 1, Collect.hashMapOf(DATABASE.qualifiedTableName("customers"), 1));
    }

    private void startConnector(boolean skipEmptyTransactions) throws InterruptedException {
        final Configuration.Builder builder = DATABASE.defaultConfig()
                .with(BinlogConnectorConfig.SNAPSHOT_MODE, BinlogConnectorConfig.SnapshotMode.NO_DATA)
                .with(BinlogConnectorConfig.INCLUDE_SCHEMA_CHANGES, false)
                .with(BinlogConnectorConfig.PROVIDE_TRANSACTION_METADATA, true)
                .with(BinlogConnectorConfig.TABLE_EXCLUDE_LIST, DATABASE.qualifiedTableName("products"));
        if (skipEmptyTransactions) {
            builder.with(SKIP_EMPTY_TRANSACTION_METADATA, true);
        }
        start(getConnectorClass(), builder.build());
        assertConnectorIsRunning();
        waitForStreamingRunning(getConnectorName(), DATABASE.getServerName());
    }

    private void inTransaction(String... statements) throws SQLException {
        try (BinlogTestConnection db = getTestDatabaseConnection(DATABASE.getDatabaseName());
                JdbcConnection connection = db.connect()) {
            connection.setAutoCommit(false);
            connection.execute(statements);
            connection.commit();
        }
    }

    private void assertDataEvent(SourceRecord record, String table, String txId) {
        assertThat(record.topic()).isEqualTo(DATABASE.topicForTable(table));
        final Struct transaction = ((Struct) record.value()).getStruct("transaction");
        assertThat(transaction.getString("id")).isEqualTo(txId);
    }
}
