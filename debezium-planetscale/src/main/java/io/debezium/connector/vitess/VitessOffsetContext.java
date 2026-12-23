/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.vitess;

import java.time.Instant;
import java.util.HashMap;
import java.util.Map;

import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.source.SourceRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.debezium.connector.SnapshotRecord;
import io.debezium.connector.vitess.connection.VitessReplicationConnection;
import io.debezium.pipeline.CommonOffsetContext;
import io.debezium.pipeline.spi.OffsetContext;
import io.debezium.pipeline.txmetadata.TransactionContext;
import io.debezium.relational.TableId;
import io.debezium.spi.schema.DataCollectionId;
import io.debezium.util.Clock;

/**
 * Current offset of the connector. There is only one instance per connector setup. We need to
 * update the offset by calling the APIs provided by this class, every time we process a new
 * ReplicationMessage.
 */
public class VitessOffsetContext extends CommonOffsetContext<SourceInfo> {
    private static final Logger LOGGER = LoggerFactory.getLogger(VitessOffsetContext.class);

    /**
     * Offset key that tells whether the snapshot of a connector that only takes a snapshot
     * ({@code snapshot.mode=initial_only}) has completed. Not stored for the other snapshot modes.
     */
    public static final String SNAPSHOT_COMPLETED_KEY = "snapshot_completed";

    private final Schema sourceInfoSchema;
    private final TransactionContext transactionContext;
    private boolean snapshotRunning;
    private boolean snapshotCompleted;
    private boolean snapshotInterrupted;

    public VitessOffsetContext(
                               VitessConnectorConfig connectorConfig,
                               Vgtid initialVgtid,
                               Instant time,
                               TransactionContext transactionContext) {
        super(new SourceInfo(connectorConfig));
        this.sourceInfo.resetVgtid(initialVgtid, time);
        this.sourceInfoSchema = sourceInfo.schema();
        this.transactionContext = transactionContext;
    }

    /**
     * Initialize VitessOffsetContext if no previous offset exists. This happens if either
     * 1. This is a new connector
     * 2. The generation has changed
     *
     * @param connectorConfig
     * @param clock
     * @return
     */
    public static VitessOffsetContext initialContext(
                                                     VitessConnectorConfig connectorConfig, Clock clock) {
        LOGGER.info("No previous offset exists. Use default VGTID.");
        final Vgtid defaultVgtid = VitessReplicationConnection.defaultVgtid(connectorConfig);
        // use the other transaction context
        TransactionContext transactionContext = connectorConfig.getTransactionMetadataFactory().getTransactionContext();
        VitessOffsetContext context = new VitessOffsetContext(
                connectorConfig, defaultVgtid, clock.currentTimeAsInstant(), transactionContext);
        return context;
    }

    /**
     * Rotate current and restart vgtid. Only rotate wen necessary.
     */
    public void rotateVgtid(Vgtid newVgtid, Instant commitTime) {
        sourceInfo.rotateVgtid(newVgtid, commitTime);
    }

    public void resetVgtid(Vgtid newVgtid, Instant commitTime) {
        sourceInfo.resetVgtid(newVgtid, commitTime);
    }

    public Vgtid getRestartVgtid() {
        return sourceInfo.getRestartVgtid();
    }

    public Vgtid getCurrentVgtid() {
        return sourceInfo.getCurrentVgtid();
    }

    public void setShard(String shard) {
        sourceInfo.setShard(shard);
    }

    /**
     * Calculate and return the offset that will be used to create the {@link SourceRecord}.
     *
     * @return
     */
    @Override
    public Map<String, ?> getOffset() {
        Map<String, Object> result = new HashMap<>();
        if (sourceInfo.getRestartVgtid() != null) {
            result.put(SourceInfo.VGTID_KEY, sourceInfo.getRestartVgtid().toString());
        }
        // An offset that was loaded from an interrupted snapshot can be stored again before the
        // snapshot is started again, with a notification for example. It has to keep the key.
        if (snapshotRunning || snapshotCompleted || snapshotInterrupted) {
            result.put(SNAPSHOT_COMPLETED_KEY, snapshotCompleted);
        }
        // put OFFSET_TRANSACTION_ID
        return transactionContext.store(result);
    }

    @Override
    public Schema getSourceInfoSchema() {
        return sourceInfoSchema;
    }

    @Override
    public boolean isInitialSnapshotRunning() {
        return snapshotRunning;
    }

    /**
     * Whether the rows that VStream copies have to be emitted as snapshot records.
     */
    public boolean isSnapshotRunning() {
        return snapshotRunning;
    }

    /**
     * Whether the snapshot of a connector that only takes a snapshot has completed.
     */
    public boolean isSnapshotCompleted() {
        return snapshotCompleted;
    }

    /**
     * Whether this offset was stored while the snapshot of a connector that only takes a snapshot
     * was still running: the snapshot was started, and stopped before it had completed. Only for a
     * connector that still only takes a snapshot, so that the other snapshot modes do not store the
     * key.
     */
    public boolean isSnapshotInterrupted() {
        return snapshotInterrupted;
    }

    @Override
    public void markSnapshotRecord(SnapshotRecord record) {
        sourceInfo.setSnapshot(record);
    }

    @Override
    public void preSnapshotStart(boolean onDemand) {
        snapshotRunning = true;
        snapshotCompleted = false;
        sourceInfo.setSnapshot(SnapshotRecord.TRUE);
    }

    @Override
    public void preSnapshotCompletion() {
        snapshotCompleted = true;
    }

    @Override
    public void postSnapshotCompletion() {
        snapshotRunning = false;
        sourceInfo.setSnapshot(SnapshotRecord.FALSE);
    }

    @Override
    public void event(DataCollectionId collectionId, Instant timestamp) {
        sourceInfo.setTimestamp(timestamp);
        sourceInfo.setTableId((TableId) collectionId);
    }

    @Override
    public TransactionContext getTransactionContext() {
        return transactionContext;
    }

    @Override
    public String toString() {
        return "VitessOffsetContext{"
                + "sourceInfo="
                + sourceInfo
                + '}';
    }

    public static class Loader implements OffsetContext.Loader<VitessOffsetContext> {

        private final VitessConnectorConfig connectorConfig;

        public Loader(VitessConnectorConfig connectorConfig) {
            this.connectorConfig = connectorConfig;
        }

        /**
         * Loads the previously stored offsets for vgtid & transaction context (e.g., epoch).
         * If offset storage per task mode is enabled, this is called only if there is no generation change.
         * If offset storage per task mode is disabled, this is called only if previous offsets exist.
         *
         * @param offset
         * @return
         */
        @Override
        public VitessOffsetContext load(Map<String, ?> offset) {
            LOGGER.info("Previous offset exists, load from {}", offset);
            final String vgtid = (String) offset.get(SourceInfo.VGTID_KEY);
            TransactionContext transactionContext = connectorConfig.getTransactionMetadataFactory()
                    .getTransactionContext().newTransactionContextFromOffsets(offset);
            VitessOffsetContext offsetContext = new VitessOffsetContext(
                    connectorConfig,
                    Vgtid.of(vgtid),
                    null,
                    transactionContext);
            Object snapshotCompleted = offset.get(SNAPSHOT_COMPLETED_KEY);
            offsetContext.snapshotCompleted = Boolean.TRUE.equals(snapshotCompleted) || "true".equals(snapshotCompleted);
            // The key is only stored by a connector that only takes a snapshot
            offsetContext.snapshotInterrupted = snapshotCompleted != null && !offsetContext.snapshotCompleted
                    && !connectorConfig.getSnapshotMode().shouldStream();
            return offsetContext;
        }
    }
}
