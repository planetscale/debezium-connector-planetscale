/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.vitess;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.debezium.DebeziumException;
import io.debezium.connector.vitess.connection.DdlMetadataExtractor;
import io.debezium.connector.vitess.connection.ReplicationConnection;
import io.debezium.connector.vitess.connection.ReplicationMessage;
import io.debezium.connector.vitess.connection.ReplicationMessageProcessor;
import io.debezium.connector.vitess.connection.VStreamCopyCompletedEventException;
import io.debezium.connector.vitess.pipeline.txmetadata.VitessTransactionInfo;
import io.debezium.pipeline.ErrorHandler;
import io.debezium.pipeline.EventDispatcher;
import io.debezium.pipeline.EventDispatcher.SnapshotReceiver;
import io.debezium.pipeline.monitor.OffsetActivityMonitor;
import io.debezium.pipeline.monitor.OffsetActivityMonitorService;
import io.debezium.pipeline.source.spi.StreamingChangeEventSource;
import io.debezium.relational.TableId;
import io.debezium.relational.Tables;
import io.debezium.schema.SchemaChangeEvent;
import io.debezium.util.Clock;
import io.debezium.util.DelayStrategy;

/**
 * Read events from source and dispatch each event using {@link EventDispatcher} to the {@link
 * io.debezium.pipeline.source.spi.ChangeEventSource}. It runs in the
 * change-event-source-coordinator thread only.
 */
public class VitessStreamingChangeEventSource implements StreamingChangeEventSource<VitessPartition, VitessOffsetContext> {
    private static final Logger LOGGER = LoggerFactory.getLogger(VitessStreamingChangeEventSource.class);

    private final EventDispatcher<VitessPartition, TableId> dispatcher;
    private final ErrorHandler errorHandler;
    private final Clock clock;
    private final VitessDatabaseSchema schema;
    private final VitessConnectorConfig connectorConfig;
    private final ReplicationConnection replicationConnection;
    private final Tables.TableFilter tableFilter;
    private final DelayStrategy pauseNoMessage;
    private final OffsetActivityMonitorService offsetActivityMonitorService;
    private OffsetActivityMonitor<VitessPartition, VitessOffsetContext> offsetActivityMonitor;

    public VitessStreamingChangeEventSource(
                                            EventDispatcher<VitessPartition, TableId> dispatcher,
                                            ErrorHandler errorHandler,
                                            Clock clock,
                                            VitessDatabaseSchema schema,
                                            VitessConnectorConfig connectorConfig,
                                            ReplicationConnection replicationConnection) {
        this.dispatcher = dispatcher;
        this.errorHandler = errorHandler;
        this.clock = clock;
        this.schema = schema;
        this.connectorConfig = connectorConfig;
        this.replicationConnection = replicationConnection;
        this.tableFilter = new Filters(connectorConfig).tableFilter();
        this.pauseNoMessage = DelayStrategy.constant(connectorConfig.getPollInterval());
        this.offsetActivityMonitorService = OffsetActivityMonitorService.lookup(connectorConfig.getServiceRegistry());

        LOGGER.info("VitessStreamingChangeEventSource is created");
    }

    @Override
    public void execute(ChangeEventSourceContext context, VitessPartition partition, VitessOffsetContext offsetContext) {
        final boolean snapshotOnly = !connectorConfig.getSnapshotMode().shouldStream();
        if (snapshotOnly && connectorConfig.offsetStoragePerTask()) {
            // A new generation of tasks starts from the VGTID of the previous one, without its offset.
            // That VGTID alone does not tell a snapshot that has completed from one that has not.
            errorHandler.setProducerThrowable(new DebeziumException(String.format(
                    "snapshot.mode=%s is not supported with %s", connectorConfig.getSnapshotMode().getValue(),
                    VitessConnectorConfig.OFFSET_STORAGE_PER_TASK.name())));
            return;
        }
        if (offsetContext == null) {
            offsetContext = VitessOffsetContext.initialContext(connectorConfig, clock);
        }
        else if (snapshotOnly) {
            if (offsetContext.isSnapshotCompleted()) {
                LOGGER.info("The snapshot has already completed and snapshot.mode is {}, not consuming the VStream",
                        connectorConfig.getSnapshotMode().getValue());
                return;
            }
            if (!offsetContext.isSnapshotInterrupted() && !offsetContext.getRestartVgtid().willTriggerVStreamCopy()) {
                // An offset of another snapshot mode, which has a position for every shard
                LOGGER.info("The stored offset has nothing to copy and snapshot.mode is {}, not consuming the VStream",
                        connectorConfig.getSnapshotMode().getValue());
                return;
            }
            // Also for the offset of another snapshot mode that was stored in the middle of a copy
            resumeInterruptedSnapshot(offsetContext);
        }
        final SnapshotReceiver<VitessPartition> snapshotReceiver = snapshotOnly ? dispatcher.getSnapshotChangeEventReceiver() : null;
        if (snapshotOnly) {
            // The copied rows are emitted as snapshot records. The receiver holds back the last
            // record, so that it can be emitted with the completion of the snapshot in its offset.
            offsetContext.preSnapshotStart(false);
        }

        try {
            AtomicReference<Throwable> error = new AtomicReference<>();
            replicationConnection.startStreaming(
                    offsetContext.getRestartVgtid(), newReplicationMessageProcessor(partition, offsetContext, snapshotReceiver), error);

            while (context.isRunning() && error.get() == null) {
                pauseNoMessage.sleepWhen(true);
            }
            if (error.get() instanceof VStreamCopyCompletedEventException) {
                // Emit the record that the receiver holds back, with the completion in its offset
                offsetContext.preSnapshotCompletion();
                snapshotReceiver.completeSnapshot();
                offsetContext.postSnapshotCompletion();
                LOGGER.info("The snapshot has completed and snapshot.mode is {}, stopped consuming the VStream",
                        connectorConfig.getSnapshotMode().getValue());
            }
            else if (error.get() != null) {
                LOGGER.error("Error during streaming", error.get());
                throw error.get();
            }
        }
        catch (Throwable e) {
            errorHandler.setProducerThrowable(e);
        }
        finally {
            try {
                // closing the connection should also disconnect the VStream gRPC channel
                replicationConnection.close();
            }
            catch (Exception e) {
                LOGGER.error("Failed to close replicationConnection", e);
            }
        }
    }

    /**
     * Prepare the offset of a snapshot or a copy that stopped before it had completed, so that
     * VStream copies what is left.
     *
     * <p>
     * VStream resumes the copy of a shard from the primary keys of the table that it was copying.
     * A shard that has a position but no such table is one that VStream does not copy any further:
     * it only streams it, and it does not report the completion of its copy. That is the state of
     * a shard whose copy has completed, but also of a shard between two of its tables, since a
     * table is removed from the VGTID when its copy is done and the next one is only added with its
     * first rows. The two cannot be told apart, so such a shard is copied again from the start.
     * That emits rows that were already emitted, and loses none.
     */
    private void resumeInterruptedSnapshot(VitessOffsetContext offsetContext) {
        Vgtid restartVgtid = offsetContext.getRestartVgtid();
        List<String> shardsToCopyAgain = new ArrayList<>();
        List<Vgtid.ShardGtid> shardGtids = new ArrayList<>();
        for (Vgtid.ShardGtid shardGtid : restartVgtid.getShardGtids()) {
            if (!shardGtid.getGtid().equals(Vgtid.EMPTY_GTID) && shardGtid.getTableLastPrimaryKeys().isEmpty()) {
                shardsToCopyAgain.add(shardGtid.getShard());
                shardGtids.add(new Vgtid.ShardGtid(shardGtid.getKeyspace(), shardGtid.getShard(), Vgtid.EMPTY_GTID));
            }
            else {
                shardGtids.add(shardGtid);
            }
        }
        if (shardsToCopyAgain.isEmpty()) {
            LOGGER.info("Resuming the snapshot that was interrupted");
            return;
        }
        LOGGER.warn("The copy was interrupted while the offset had no table that was being copied for shards {}. "
                + "The tables of these shards are copied again from the start, so rows that were already captured are captured again.",
                shardsToCopyAgain);
        offsetContext.resetVgtid(Vgtid.of(shardGtids), null);
    }

    @Override
    public Optional<OffsetActivityMonitor<VitessPartition, VitessOffsetContext>> getOffsetActivityMonitor() {
        if (offsetActivityMonitor == null) {
            offsetActivityMonitor = new VitessOffsetActivityMonitor(connectorConfig.getOffsetActivityMonitorInterval());
        }
        return Optional.of(offsetActivityMonitor);
    }

    private ReplicationMessageProcessor newReplicationMessageProcessor(VitessPartition partition,
                                                                       VitessOffsetContext offsetContext,
                                                                       SnapshotReceiver<VitessPartition> snapshotReceiver) {
        return (message, newVgtid) -> {
            // Invoked on the gRPC response thread; the monitor is registered on the coordinator
            // thread before streaming is started, so it is safely published by the thread start
            offsetActivityMonitorService.pulse(partition, offsetContext);

            // The snapshot receiver holds back the last row, which has the offset to resume the copy
            // from. Any other event would be sent ahead of that row, with an offset that is past it,
            // and a restart from that offset would skip the row. So while the snapshot is running,
            // only rows are sent: no transaction metadata, heartbeats and schema changes.
            final boolean onlyRows = snapshotReceiver != null && offsetContext.isSnapshotRunning();

            if (message.isTransactionalMessage()) {
                // Tx BEGIN/COMMIT event
                if (message.getOperation() == ReplicationMessage.Operation.BEGIN) {
                    // When BEGIN event is received, newVgtid will have been populated with the transaction's vgtid, rotate
                    // to set currentVgtid to newVgtid and restartVgtid to the previous transaction VGTID
                    offsetContext.rotateVgtid(newVgtid, message.getCommitTime());
                    // send to transaction topic
                    if (!onlyRows) {
                        VitessTransactionInfo transactionInfo = new VitessTransactionInfo(message.getTransactionId(), message.getShard());
                        dispatcher.dispatchTransactionStartedEvent(partition, transactionInfo, offsetContext, message.getCommitTime());
                    }
                }
                else {
                    // When COMMIT event is received, all events have been processed except for this COMMIT event
                    // We reset the VGTID such that current & restart VGTIDs are equal to this transaction's VGTID
                    // We send one final event (transaction committed), the offset will only be committed if that event
                    // is sent successfully.
                    // If transaction metadata is disabled, then the offset will not be updated until a message of the next
                    // transaction is sent (next transaction's restartVgtid = this transaction's currentVgtid)
                    offsetContext.resetVgtid(newVgtid, message.getCommitTime());
                    if (!onlyRows) {
                        // send to transaction topic
                        dispatcher.dispatchTransactionCommittedEvent(partition, offsetContext, message.getCommitTime());
                        // Send a heartbeat event if time has elapsed
                        dispatcher.dispatchHeartbeatEvent(partition, offsetContext);
                    }
                }
            }
            else if (message.getOperation() == ReplicationMessage.Operation.OTHER) {
                offsetContext.rotateVgtid(newVgtid, message.getCommitTime());
            }
            else if (message.getOperation() == ReplicationMessage.Operation.DDL) {
                offsetContext.rotateVgtid(newVgtid, message.getCommitTime());
                offsetContext.setShard(message.getShard());

                // DDLs events are only published if the schema change history is enabled, so we should skip parsing DDL events if it's disabled
                if (connectorConfig.isSchemaChangesHistoryEnabled() && !onlyRows) {
                    DdlMetadataExtractor metadataExtractor = new DdlMetadataExtractor(message);
                    TableId tableId = VitessDatabaseSchema.parse(metadataExtractor.getTable());
                    offsetContext.event(tableId, message.getCommitTime());
                    String ddlStatement = message.getStatement();
                    SchemaChangeEvent.SchemaChangeEventType eventType = metadataExtractor.getSchemaChangeEventType();
                    SchemaChangeEvent schemaChangeEvent = SchemaChangeEvent.of(
                            eventType,
                            partition,
                            offsetContext,
                            connectorConfig.getKeyspace(),
                            null,
                            ddlStatement,
                            null,
                            false);
                    dispatcher.dispatchSchemaChangeEvent(partition, offsetContext, null, (receiver) -> {
                        try {
                            receiver.schemaChangeEvent(schemaChangeEvent);
                        }
                        catch (Exception e) {
                            throw new DebeziumException(e);
                        }
                    });
                }
            }
            else if (message.getOperation().equals(ReplicationMessage.Operation.HEARTBEAT)) {
                if (!onlyRows) {
                    dispatcher.dispatchHeartbeatEvent(partition, offsetContext);
                }
            }
            else {
                // DML event
                TableId tableId = VitessDatabaseSchema.parse(message.getTable());
                Objects.requireNonNull(tableId);

                offsetContext.event(tableId, message.getCommitTime());
                offsetContext.setShard(message.getShard());
                if (onlyRows) {
                    if (!tableFilter.isIncluded(tableId)) {
                        // Unlike dispatchDataChangeEvent, dispatchSnapshotEvent does not apply the table
                        // filter. VStream also sends the rows of the tables of table.exclude.list.
                        LOGGER.trace("Skipping the row of table {}, which is not captured", tableId);
                        return;
                    }
                    // All the changes go through the snapshot receiver to keep them in order
                    dispatcher.dispatchSnapshotEvent(
                            partition,
                            tableId,
                            new VitessChangeRecordEmitter(
                                    partition, offsetContext, clock, connectorConfig, schema, message, true),
                            snapshotReceiver);
                }
                else {
                    dispatcher.dispatchDataChangeEvent(
                            partition,
                            tableId,
                            new VitessChangeRecordEmitter(
                                    partition, offsetContext, clock, connectorConfig, schema, message));
                }
            }
        };
    }
}
