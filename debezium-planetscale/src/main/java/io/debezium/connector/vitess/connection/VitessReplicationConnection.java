/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.vitess.connection;

import java.time.Instant;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import com.planetscale.debezium.mtls.TlsUtils;

import io.grpc.*;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.debezium.DebeziumException;
import io.debezium.config.CommonConnectorConfig;
import io.debezium.connector.vitess.Vgtid;
import io.debezium.connector.vitess.VitessConnector;
import io.debezium.connector.vitess.VitessConnectorConfig;
import io.debezium.connector.vitess.VitessDatabaseSchema;
import io.debezium.connector.vitess.VitessMetadata;
import io.debezium.connector.vitess.pipeline.txmetadata.ShardEpochMap;
import io.debezium.relational.RelationalDatabaseConnectorConfig;
import io.debezium.relational.TableId;
import io.debezium.util.Strings;

import io.grpc.stub.MetadataUtils;
import io.grpc.stub.StreamObserver;
import io.vitess.client.Proto;

import io.vitess.proto.Topodata;
import io.vitess.proto.Vtgate;
import io.vitess.proto.grpc.VitessGrpc;

import binlogdata.Binlogdata;
import binlogdata.Binlogdata.VEvent;

import javax.net.ssl.SSLException;

/**
 * Connection to VTGate to replication messages. Also connect to VTCtld to get the latest {@link
 * Vgtid} if no previous offset exists.
 */
@SuppressWarnings("unused")
public class VitessReplicationConnection implements ReplicationConnection {

  private static final Logger LOGGER = LoggerFactory.getLogger(VitessReplicationConnection.class);

  private final MessageDecoder messageDecoder;
  private final VitessConnectorConfig config;
  // Channel closing is invoked from the change-event-source-coordinator thread
  private final AtomicReference<ManagedChannel> managedChannel = new AtomicReference<>();

  public VitessReplicationConnection(VitessConnectorConfig config, VitessDatabaseSchema schema) {
    this.messageDecoder = new VStreamOutputMessageDecoder(schema);
    this.config = config;
  }

  /**
   * Execute SQL statement via vtgate gRPC.
   * @param sqlStatement The SQL statement to be executed
   * @throws StatusRuntimeException if the connection is not valid, or SQL statement can not be successfully exected
   */
  public Vtgate.ExecuteResponse execute(String sqlStatement) {
    LOGGER.debug("Executing sqlStament {}", sqlStatement);
    ManagedChannel channel = getOrReplaceChannel();

    Vtgate.ExecuteRequest request = Vtgate.ExecuteRequest.newBuilder()
            .setQuery(Proto.bindQuery(sqlStatement, Collections.emptyMap()))
            .build();
    return newBlockingStub(channel).execute(request);
  }

  /**
   * Quote an identifier (e.g. a keyspace or table name) so it can be safely interpolated into
   * SQL sent to vtgate: wrap it in backticks and escape any embedded backtick by doubling it.
   * Required because keyspace/table names can legally contain characters that are not valid
   * in bare MySQL identifiers (e.g. hyphens).
   */
  public String quoteIdentifier(String identifier) {
    return "`" + identifier.replace("`", "``") + "`";
  }

  public Vtgate.ExecuteResponse execute(String sqlStatement, String shard) {
    LOGGER.info("Executing sqlStament {}", sqlStatement);
    ManagedChannel channel = getOrReplaceChannel();

    String target = String.format("%s:%s@%s", config.getKeyspace(), shard, config.getTabletType());
    Vtgate.Session session = Vtgate.Session.newBuilder().setTargetString(target).setAutocommit(true).build();
    LOGGER.debug("Autocommit {}", session.getAutocommit());
    Vtgate.ExecuteRequest request = Vtgate.ExecuteRequest.newBuilder()
            .setQuery(Proto.bindQuery(sqlStatement, Collections.emptyMap()))
            .setSession(session)
            .build();
    return newBlockingStub(channel).execute(request);
  }

  @Override
  public void startStreaming(
          Vgtid vgtid, ReplicationMessageProcessor processor, AtomicReference<Throwable> error) {
    Objects.requireNonNull(vgtid);

    ManagedChannel channel = getOrReplaceChannel();

    VitessGrpc.VitessStub stub = newStub(channel);

    Map<String, String> grpcHeaders = config.getGrpcHeaders();
    if (!grpcHeaders.isEmpty()) {
      LOGGER.info("Setting VStream gRPC headers: {}", grpcHeaders);
      Metadata metadata = new Metadata();
      for (Map.Entry<String, String> entry : grpcHeaders.entrySet()) {
        metadata.put(Metadata.Key.of(entry.getKey(), Metadata.ASCII_STRING_MARSHALLER), entry.getValue());
      }
      stub = stub.withInterceptors(MetadataUtils.newAttachHeadersInterceptor(metadata));
    }

    StreamObserver<Vtgate.VStreamResponse> responseObserver = new StreamObserver<Vtgate.VStreamResponse>() {
      private List<VEvent> bufferedEvents = new ArrayList<>();
      private Vgtid newVgtid;
      private boolean beginEventSeen;
      private boolean commitEventSeen;
      private int numOfRowEvents;
      private int numResponses;
      private boolean isInVStreamCopy = vgtid.willTriggerVStreamCopy();
      // With snapshot.mode=initial_only the VStream is no longer consumed once the copy has completed
      private final boolean stopOnCopyCompleted = !config.getSnapshotMode().shouldStream();
      private boolean copyCompletedOnAllShards;

      @Override
      public void onNext(Vtgate.VStreamResponse response) {
        if (stopOnCopyCompleted && copyCompletedOnAllShards) {
          // The caller is closing the VStream, ignore what is still received until then
          return;
        }
        LOGGER.debug("Received {} VEvents in the VStreamResponse:",
                response.getEventsCount());
        boolean sendNow = false;
        boolean heartbeatReceived = false;
        for (VEvent event : response.getEventsList()) {
          LOGGER.debug("VEvent: {}", event);
          switch (event.getType()) {
            case ROW:
              numOfRowEvents++;
              break;
            case VGTID:
              // We always use the latest VGTID if any.
              if (newVgtid != null) {
                if (newVgtid.getRawVgtid().getShardGtidsList().stream().findFirst().map(s -> s.getTablePKsCount() == 0).orElse(false)
                        && event.getVgtid().getShardGtidsList().stream().findFirst().map(s -> 0 < s.getTablePKsCount()).orElse(false)) {
                  LOGGER.info("Received more than one VGTID events during a copy operation and the previous one is {}. Using the latest: {}",
                          newVgtid.toString(),
                          event.getVgtid().toString());
                }
                else {
                  LOGGER.warn("Received more than one VGTID events and the previous one is {}. Using the latest: {}",
                          newVgtid.toString(),
                          event.getVgtid().toString());
                }
              }
              newVgtid = Vgtid.of(event.getVgtid());
              break;
            case BEGIN:
              // We should only see BEGIN before seeing COMMIT.
              if (commitEventSeen) {
                String msg = "Received BEGIN event after receiving COMMIT event";
                setError(msg);
                return;
              }
              if (beginEventSeen) {
                String msg = "Received duplicate BEGIN events";
                // During a copy operation, we receive the duplicate event once when no record is copied.
                String eventTypes = bufferedEvents.stream().map(VEvent::getType).map(Objects::toString).collect(Collectors.joining(", "));
                if (eventTypes.equals("BEGIN, FIELD") || eventTypes.equals("BEGIN, FIELD, VGTID") || eventTypes.equals("COPY_COMPLETED, BEGIN, FIELD")
                        || eventTypes.equals("COPY_COMPLETED, BEGIN, FIELD, VGTID")) {
                  msg += String.format(" during a copy operation. No harm to skip the buffered events. Buffered event types: %s",
                          eventTypes);
                  LOGGER.info(msg);
                  reset();
                }
                else {
                  setError(msg);
                  return;
                }
              }
              beginEventSeen = true;
              break;
            case COMMIT:
              // We should only see COMMIT after seeing BEGIN.
              if (!beginEventSeen) {
                String msg = "Received COMMIT event before receiving BEGIN event";
                setError(msg);
                return;
              }
              if (commitEventSeen) {
                String msg = "Received duplicate COMMIT events";
                setError(msg);
                return;
              }
              commitEventSeen = true;
              messageDecoder.setCommitTimestamp(Instant.ofEpochSecond(event.getTimestamp()));
              break;
            case DDL:
            case OTHER:
              // If receiving DDL and OTHER, process them immediately to rotate vgtid in offset.
              // For example, the response can be:
              // [VGTID, DDL]. This is an DDL event.
              // [VGTID, OTHER]. This is the first response if "current" is used as starting gtid.
              sendNow = true;
              break;
            case HEARTBEAT:
              heartbeatReceived = true;
              // Mark sendNow true since begin/commit events may not have been received for just heartbeat events
              sendNow = true;
              break;
            case COPY_COMPLETED:
              // vtgate sends one COPY_COMPLETED event per shard, followed by a final one without
              // keyspace and shard once the copy has completed on all shards.
              if (event.getKeyspace().isEmpty() && event.getShard().isEmpty()) {
                LOGGER.info("Received COPY_COMPLETED event for all keyspaces and shards");
                copyCompletedOnAllShards = true;
              }
              break;
          }
          bufferedEvents.add(event);
        }

        numResponses++;

        // We only proceed when we receive a complete transaction after seeing both BEGIN and COMMIT events,
        // OR if sendNow flag is true (meaning we should process buffered events immediately).
        if ((!beginEventSeen || !commitEventSeen) && !sendNow) {
          LOGGER.debug("Received partial transaction: number of responses so far is {}", numResponses);
          stopIfCopyCompleted();
          return;
        }
        if (numResponses > 1) {
          LOGGER.debug("Processing multi-response transaction: number of responses is {}", numResponses);
        }
        // If there is a heartbeat event we do not want to skip (we want to send the heartbeat)
        if (newVgtid == null && !heartbeatReceived) {
          LOGGER.warn("Skipping because no vgtid is found in buffered event types: {}",
                  bufferedEvents.stream().map(VEvent::getType).map(Objects::toString).collect(Collectors.joining(", ")));
          reset();
          stopIfCopyCompleted();
          return;
        }

        // Send the buffered events that belong to the same transaction.
        try {
          int rowEventSeen = 0;
          for (int i = 0; i < bufferedEvents.size(); i++) {
            Binlogdata.VEvent event = bufferedEvents.get(i);
            if (event.getType() == Binlogdata.VEventType.ROW) {
              rowEventSeen++;
            }
            if (isInVStreamCopy && event.getType() == Binlogdata.VEventType.COPY_COMPLETED) {
              isInVStreamCopy = false;
            }
            messageDecoder.processMessage(bufferedEvents.get(i), processor, newVgtid, isInVStreamCopy);
          }
        }
        catch (InterruptedException e) {
          LOGGER.error("Message processing is interrupted", e);
          // Only propagate the first error
          error.compareAndSet(null, e);
          Thread.currentThread().interrupt();
        }
        finally {
          reset();
        }
        stopIfCopyCompleted();
      }

      /**
       * Report that the copy has completed on all shards, after the transactions received so far have
       * been handed to the decoder. Only used with {@code snapshot.mode=initial_only}.
       */
      private void stopIfCopyCompleted() {
        if (stopOnCopyCompleted && copyCompletedOnAllShards) {
          LOGGER.info("Stop consuming the VStream because the copy has completed and snapshot.mode is initial_only");
          // Only propagate the first error
          error.compareAndSet(null, new VStreamCopyCompletedEventException());
          reset();
        }
      }

      @Override
      public void onError(Throwable t) {
        LOGGER.error("VStream streaming onError. Status: {}", Status.fromThrowable(t), t);
        // Only propagate the first error
        error.compareAndSet(null, t);
        reset();
      }

      @Override
      public void onCompleted() {
        LOGGER.info("VStream streaming completed.");
        reset();
      }

      private void reset() {
        bufferedEvents.clear();
        newVgtid = null;
        beginEventSeen = false;
        commitEventSeen = false;
        numOfRowEvents = 0;
        numResponses = 0;
      }

      /**
       * Create and set an error for error handler and reset.
       */
      private void setError(String msg) {
        msg += String.format(". Buffered event types: %s",
                bufferedEvents.stream().map(VEvent::getType).map(Objects::toString).collect(Collectors.joining(", ")));
        LOGGER.error(msg);
        error.compareAndSet(null, new DebeziumException(msg));
        reset();
      }
    };

    Vtgate.VStreamFlags.Builder vStreamFlagsBuilder = Vtgate.VStreamFlags.newBuilder()
            .setStopOnReshard(config.getStopOnReshard())
            .setExcludeKeyspaceFromTableName(config.getExcludeKeyspaceFromTableName())
            .setHeartbeatInterval(getHeartbeatSeconds())
            .setStreamKeyspaceHeartbeats(config.getStreamKeyspaceHeartbeats())
            .setCellPreference(config.getCellPreference().getValue());

    if (!Strings.isNullOrEmpty(config.getCells())) {
      vStreamFlagsBuilder.setCells(config.getCells());
    }
    if (!Strings.isNullOrEmpty(config.getConfig().getString(CommonConnectorConfig.SNAPSHOT_MODE_TABLES))) {
      final List<String> allTables = new VitessMetadata(config).getTables();
      List<String> tablesToCopy = VitessConnector.getTablesToCopyByPrefix(config, allTables);
      vStreamFlagsBuilder.addAllTablesToCopy(tablesToCopy);
    }
    Vtgate.VStreamFlags vStreamFlags = vStreamFlagsBuilder.build();

    // Add filtering for whitelist tables and snapshot select statement overrides
    Binlogdata.Filter.Builder filterBuilder = buildFilter(() -> new VitessMetadata(config).getTables());
    // Providing a vgtid MySQL56/19eb2657-abc2-11ea-8ffc-0242ac11000a:1-61 here will make VStream to
    // start receiving row-changes from MySQL56/19eb2657-abc2-11ea-8ffc-0242ac11000a:1-62
    Vtgate.VStreamRequest.Builder vstreamBuilder = Vtgate.VStreamRequest.newBuilder()
            .setVgtid(vgtid.getRawVgtid())
            .setTabletType(
                    toTopodataTabletType(VitessTabletType.valueOf(config.getTabletType())))
            .setFlags(vStreamFlags);
    if (filterBuilder.getRulesCount() > 0) {
      vstreamBuilder.setFilter(filterBuilder);
    }
    Vtgate.VStreamRequest request = vstreamBuilder.build();
    stub.vStream(
            request,
            responseObserver);
    LOGGER.info("Started VStream {}", request);
  }

  /** Matches every table. This is the rule that vtgate uses when a VStream is started without a filter. */
  static final String MATCH_ALL_TABLES = "/.*";

  /**
   * Build the VStream filter. A filter with rules restricts the VStream to the tables that match a
   * rule, and VStream uses the first rule that matches a table, both for the rows that it copies
   * and for the changes that it streams.
   *
   * <ul>
   * <li>Without a table include list and without select overrides there are no rules, and vtgate
   * streams all the tables.</li>
   * <li>With a table include list there is one rule for each of its tables, with the select
   * override of the table if there is one.</li>
   * <li>With select overrides only, there is one rule for each override, followed by a rule that
   * matches all the tables. The other tables are then streamed as they are without a filter,
   * including the tables that are created after the VStream has started.</li>
   * </ul>
   *
   * @param allTables supplies all the tables of the keyspace; not used without a table include
   *            list and without select overrides
   * @return the filter, without rules if the VStream needs no filter
   * @throws DebeziumException if a select override is for a table that is not in the keyspace, or
   *             if the tables of the keyspace are not known while there are select overrides
   */
  Binlogdata.Filter.Builder buildFilter(Supplier<List<String>> allTables) {
    Binlogdata.Filter.Builder filterBuilder = Binlogdata.Filter.newBuilder();
    Map<String, String> selectOverrides = getSnapshotSelectOverrides();
    boolean hasIncludeList = !Strings.isNullOrEmpty(config.tableIncludeList());
    if (selectOverrides.isEmpty() && !hasIncludeList) {
      return filterBuilder;
    }

    List<String> existingTables = allTables.get();
    if (!selectOverrides.isEmpty()) {
      // Debezium documents the property as one that only affects the snapshot
      LOGGER.warn("snapshot.select.statement.overrides is set for tables {}. The statements are used as VStream filters, "
              + "so they filter the changes that are streamed as well as the rows that are copied.", selectOverrides.keySet());
      checkSelectOverrides(selectOverrides, existingTables);
    }

    if (!hasIncludeList) {
      selectOverrides.forEach((table, sql) -> {
        LOGGER.info("Using the snapshot select statement override for table {}: {}", table, sql);
        filterBuilder.addRules(Binlogdata.Rule.newBuilder().setMatch(table).setFilter(sql).build());
      });
      // The overrides come first: the first rule that matches a table is the one that is used
      LOGGER.info("Add vstream table filtering: {}", MATCH_ALL_TABLES);
      filterBuilder.addRules(Binlogdata.Rule.newBuilder().setMatch(MATCH_ALL_TABLES).build());
      return filterBuilder;
    }

    List<String> tables = VitessConnector.getIncludedTables(config, existingTables);
    for (String table : tables) {
      String sql = selectOverrides.get(table);
      if (sql == null) {
        sql = "select * from " + quoteIdentifier(table);
      }
      else {
        LOGGER.info("Using the snapshot select statement override for table {}: {}", table, sql);
      }
      // See rule in: https://github.com/vitessio/vitess/blob/release-14.0/go/vt/vttablet/tabletserver/vstreamer/planbuilder.go#L316
      Binlogdata.Rule rule = Binlogdata.Rule.newBuilder().setMatch(table).setFilter(sql).build();
      LOGGER.info("Add vstream table filtering: {}", rule.getMatch());
      filterBuilder.addRules(rule);
    }
    for (String table : selectOverrides.keySet()) {
      if (!tables.contains(table)) {
        LOGGER.warn("Ignoring the snapshot select statement override for table {} because the table is not captured", table);
      }
    }
    return filterBuilder;
  }

  /**
   * Reject select overrides that would not be applied to the table that they are meant for.
   *
   * <p>
   * A rule only matches a table with exactly the same name. VStream rejects a rule for a table that
   * does not exist only when it copies, and with a table include list such an override gets no rule
   * at all. In both cases a table that was meant by a misspelled override can be captured without
   * its filter: through the rule that matches all the tables, or because the table include list
   * matches without regard to case.
   */
  private void checkSelectOverrides(Map<String, String> selectOverrides, List<String> existingTables) {
    if (existingTables.isEmpty()) {
      // The lookup of the tables returns an empty list when its query fails. Without rules no
      // filter is sent, and the tables would be streamed without their select overrides.
      // The lookup also fails during an outage of vtgate or of the tablets, which the connector
      // recovers from by retrying. The cause makes the error handler retry this failure as well.
      String message = String.format(
              "No tables were found in keyspace %s, so the snapshot select statement overrides for tables %s cannot be applied. "
                      + "Check that the keyspace has tables and that the connector can list them.",
              config.getKeyspace(), selectOverrides.keySet());
      throw new DebeziumException(message, Status.UNAVAILABLE.withDescription(message).asRuntimeException());
    }
    List<String> missingTables = selectOverrides.keySet().stream()
            .filter(table -> !existingTables.contains(table))
            .collect(Collectors.toList());
    if (!missingTables.isEmpty()) {
      throw new DebeziumException(String.format(
              "The snapshot select statement overrides are for tables that are not in keyspace %s: %s. "
                      + "Table names are case sensitive. Fix or remove these overrides.",
              config.getKeyspace(), missingTables));
    }
    selectOverrides.forEach(this::checkSelectOverrideStatement);
  }

  /**
   * The table that a select statement reads from, with a dot after it if that table is qualified.
   * A {@code from} directly after a backtick is the end of a quoted column that is named from.
   */
  private static final Pattern SELECT_FROM = Pattern.compile("(?<!`)\\bfrom(?:\\s*(`(?:[^`]|``)+`)|\\s+([^\\s`.,;()]+))(\\s*\\.)?", Pattern.CASE_INSENSITIVE);

  /**
   * Reject a select override that does not read from its own table.
   *
   * <p>
   * VStream does not report every statement that it cannot use when the stream starts. While it
   * copies, vtgate retries the failure by itself and goes on without copying that table and the
   * tables after it, and the failure only arrives at the first change to the table. A table with
   * its keyspace is the way the Debezium documentation writes these statements, and VStream does
   * not accept it, so that mistake and a statement for another table are caught here. The other
   * things that VStream does not accept, in the {@code WHERE} clause, need a SQL parser to check.
   */
  private void checkSelectOverrideStatement(String table, String statement) {
    Matcher from = SELECT_FROM.matcher(statement);
    if (!from.find()) {
      // A misspelled FROM, for example, which VStream cannot parse
      throw new DebeziumException(String.format(
              "The snapshot select statement override for table %s has no FROM. It has to select from %s: %s",
              table, table, statement));
    }
    String name = from.group(2);
    if (name == null) {
      String quoted = from.group(1);
      name = quoted.substring(1, quoted.length() - 1).replace("``", "`");
    }
    if (from.group(3) != null) {
      throw new DebeziumException(String.format(
              "The snapshot select statement override for table %s selects from a table with a keyspace or database, "
                      + "which VStream does not support. Select from %s without the keyspace: %s",
              table, table, statement));
    }
    if (!name.equals(table)) {
      throw new DebeziumException(String.format(
              "The snapshot select statement override for table %s selects from table %s. "
                      + "It has to select from %s, and table names are case sensitive: %s",
              table, name, table, statement));
    }
  }

  /**
   * Get the statements of {@code snapshot.select.statement.overrides} by table name. The statement
   * is sent as the VStream filter of the table, so it applies to the rows that are copied as well
   * as to the changes that are streamed, and it has to be a statement that VStream filters support.
   *
   * @throws DebeziumException if a select override is for a table in another keyspace than the one
   *             of the connector, which also is what a misspelled keyspace looks like, or if the
   *             list of overrides and the statement properties do not match
   */
  Map<String, String> getSnapshotSelectOverrides() {
    checkSelectOverrideProperties();
    Map<String, String> selectOverrides = new LinkedHashMap<>();
    config.getSnapshotSelectOverridesByTable().forEach((dataCollectionId, statement) -> {
      TableId tableId = (TableId) dataCollectionId;
      String keyspace = tableId.schema() != null ? tableId.schema() : tableId.catalog();
      if (keyspace != null && !keyspace.equals(config.getKeyspace())) {
        // Ignoring it would leave the table that was meant captured without its filter
        throw new DebeziumException(String.format(
                "The snapshot select statement override for table %s is not for keyspace %s, the keyspace of this connector. "
                        + "Keyspace names are case sensitive. Fix or remove this override.",
                tableId, config.getKeyspace()));
      }
      if (selectOverrides.put(tableId.table(), statement) != null) {
        throw new DebeziumException(String.format(
                "There is more than one snapshot select statement override for table %s of keyspace %s, with and without the keyspace. "
                        + "Keep one of them.",
                tableId.table(), config.getKeyspace()));
      }
    });
    return selectOverrides;
  }

  /**
   * Reject a list of select overrides that does not match the statement properties.
   *
   * <p>
   * Debezium ignores a table of the list that has no statement property under exactly the same
   * name, with only a warning, and ignores a statement property for a table that is not in the
   * list. A misspelled name on either side would then leave the table captured without its filter.
   */
  private void checkSelectOverrideProperties() {
    String listProperty = RelationalDatabaseConnectorConfig.SNAPSHOT_SELECT_STATEMENT_OVERRIDES_BY_TABLE.name();
    String statementPrefix = listProperty + ".";
    List<String> configured = config.getConfig().getTrimmedStrings(RelationalDatabaseConnectorConfig.SNAPSHOT_SELECT_STATEMENT_OVERRIDES_BY_TABLE, ",");
    // An empty property and a stray comma leave blank entries, which Debezium skips
    List<String> listed = configured == null ? List.of()
            : configured.stream().filter(table -> !table.isEmpty()).collect(Collectors.toList());

    List<String> withoutStatement = listed.stream()
            .filter(table -> Strings.isNullOrBlank(config.getConfig().getString(statementPrefix + table)))
            .map(table -> statementPrefix + table)
            .collect(Collectors.toList());
    if (!withoutStatement.isEmpty()) {
      throw new DebeziumException(String.format(
              "%s lists tables that have no statement. Set these properties, with exactly these names, or remove the tables from the list: %s",
              listProperty, withoutStatement));
    }

    List<String> notListed = config.getConfig().asMap().keySet().stream()
            .filter(property -> property.startsWith(statementPrefix))
            .filter(property -> !listed.contains(property.substring(statementPrefix.length())))
            .sorted()
            .collect(Collectors.toList());
    if (!notListed.isEmpty()) {
      throw new DebeziumException(String.format(
              "These snapshot select statement overrides are for tables that are not in %s, so they would be ignored. "
                      + "Add the tables to the list, with exactly the same names, or remove the properties: %s",
              listProperty, notListed));
    }
  }

  private int getHeartbeatSeconds() {
    long secondsLong = config.getHeartbeatInterval().toSeconds();
    if (secondsLong > Integer.MAX_VALUE) {
      LOGGER.warn("Heartbeat interval {} seconds exceeds the maximum value of integer, using max value", secondsLong);
      return Integer.MAX_VALUE;
    }
    else {
      return (int) secondsLong;
    }
  }

  private VitessGrpc.VitessStub newStub(ManagedChannel channel) {
    return VitessGrpc.newStub(channel);
  }

  private VitessGrpc.VitessBlockingStub newBlockingStub(ManagedChannel channel) {
    return VitessGrpc.newBlockingStub(channel);
  }

  private String buildAuthHeaderValue() {
    String user = config.getVtgateUsername();
    String password = config.getVtgatePassword();
    Objects.requireNonNull(user, "vtgate username must not be null");
    Objects.requireNonNull(password, "vtgate password must not be null");
    if (user.isEmpty() || user.isBlank()) {
      throw new IllegalArgumentException("Cannot connect to Planetscale with empty or blank username");
    } else if (password.isEmpty() || password.isBlank()) {
      throw new IllegalArgumentException("Cannot connect to Planetscale with empty or blank password");
    }
    String preimage = user + ":" + password;
    String encoded = Base64.getEncoder().encodeToString(preimage.getBytes());
    return "Basic " + encoded;
  }

  private ManagedChannel getOrReplaceChannel() {
    ManagedChannel channel = newChannel(config.getVtgateHost(), config.getVtgatePort(), config.getGrpcMaxInboundMessageSize());
    ManagedChannel old = managedChannel.getAndSet(channel);
    if (old != null) {
      old.shutdownNow();
    }
    return channel;
  }

  @SuppressWarnings("deprecation")
  private ManagedChannel newChannel(String vtgateHost, int vtgatePort, int maxInboundMessageSize) {
    // mTLS detection happens based on custom properties being set, because the upstream Vitess adapter does not yet
    // ship support for it.
    ChannelCredentials channelCredentials = null;
    var rawConfig = config.getConfig();
    if (rawConfig.hasKey(TlsUtils.TLS_CREDENTIAL_FILE) || rawConfig.hasKey(TlsUtils.TLS_CREDENTIAL_BASE64)) {
      // we have a certificate via either a file or b64 encoded payload
      channelCredentials = TlsUtils.INSTANCE.tlsCredential(rawConfig);
    }

    String authHeader = buildAuthHeaderValue();
    Metadata headers = new Metadata();
    if (!authHeader.isEmpty()) {
      headers.put(Metadata.Key.of("authorization", Metadata.ASCII_STRING_MARSHALLER), authHeader);
    } else {
      throw new IllegalStateException("Auth header was empty");
    }

    final NettyChannelBuilder channelBuilder;
    if (channelCredentials != null) {
      channelBuilder = NettyChannelBuilder.forAddress(vtgateHost, vtgatePort, channelCredentials);
    } else {
      channelBuilder = NettyChannelBuilder.forAddress(vtgateHost, vtgatePort)
              .useTransportSecurity();
    }
    return channelBuilder
            .maxInboundMessageSize(maxInboundMessageSize)
            .keepAliveTime(config.getKeepaliveInterval().toMillis(), TimeUnit.MILLISECONDS)
            .intercept(MetadataUtils.newAttachHeadersInterceptor(headers))
            .build();
  }

  /** Close the gRPC connection to VStream */
  @Override
  public void close() throws Exception {
    LOGGER.info("Closing replication connection");
    ManagedChannel channel = managedChannel.get();
    if (channel == null) {
      LOGGER.info("No channel to close.");
      return;
    }
    channel.shutdownNow();
    LOGGER.trace("VStream GRPC channel shutdownNow is invoked.");
    if (channel.awaitTermination(5, TimeUnit.SECONDS)) {
      LOGGER.info("VStream GRPC channel is shutdown in time.");
    }
    else {
      LOGGER.warn("VStream GRPC channel is not shutdown in time. Give up waiting.");
    }
  }

  public static Vgtid buildVgtid(String keyspace, List<String> shards, List<String> gtids) {
    Binlogdata.VGtid.Builder builder = Binlogdata.VGtid.newBuilder();
    Vgtid vgtid;
    if (shards == null || shards.isEmpty()) {
      vgtid = Vgtid.of(builder.addShardGtids(
                      Binlogdata.ShardGtid.newBuilder()
                              .setKeyspace(keyspace)
                              .setGtid(Vgtid.CURRENT_GTID)
                              .build())
              .build());
    }
    else {
      for (int i = 0; i < shards.size(); i++) {
        String shard = shards.get(i);
        String gtid = gtids.get(i);
        builder.addShardGtids(
                Binlogdata.ShardGtid.newBuilder()
                        .setKeyspace(keyspace)
                        .setShard(shard)
                        .setGtid(gtid)
                        .build());
      }
      vgtid = Vgtid.of(builder.build());
    }
    LOGGER.info("Default VGTID '{}' for keyspace {}, shards: {}, gtids {}", vgtid, keyspace, shards, gtids);
    return vgtid;
  }

  /**
   * Get latest replication position. If offset storage mode is enabled, then read the vgtid that was set
   * by {@link io.debezium.connector.vitess.VitessConnectorTask#getConfigWithOffsets} for the task vgtid
   * property. If not then read it from the configs or get the shards from Vitess to initialize.
   *
   * @param config
   * @return default vgtid
   */
  public static Vgtid defaultVgtid(VitessConnectorConfig config) {
    Vgtid vgtid;
    if (config.offsetStoragePerTask()) {
      List<String> shards = config.getVitessTaskKeyShards();
      vgtid = config.getVitessTaskVgtid();
      LOGGER.info("VGTID is set for the keyspace: {}, shards: {}, vgtid: {}",
              config.getKeyspace(), shards, vgtid);
    }
    else {
      // If offset storage per task is disabled, then find the vgtid elsewhere
      if (config.getShard() == null || config.getShard().isEmpty()) {
        // This case is not supported by the Vitess, so our workaround is to get all the shards from vtgate.
        if (Vgtid.EMPTY_GTID.equals(config.getVgtid())) {
          List<String> shards = new VitessMetadata(config).getShards();
          List<String> gtids = Collections.nCopies(shards.size(), config.getVgtid());
          vgtid = buildVgtid(config.getKeyspace(), shards, gtids);
        }
        else {
          // Passing in empty lists will result in "CURRENT" set for all shards
          vgtid = buildVgtid(config.getKeyspace(), Collections.emptyList(), Collections.emptyList());
        }
        LOGGER.info("Default VGTID '{}' is set to the current gtid of all shards from keyspace: {}",
                vgtid, config.getKeyspace());
      }
      else {
        // There is a shard specified in the config
        List<String> shards = config.getShard();
        String vgtidString = config.getVgtid();
        List<String> gtids;
        if (Vgtid.CURRENT_GTID.equals(vgtidString) ||
                Vgtid.EMPTY_GTID.equals(vgtidString)) {
          gtids = Collections.nCopies(shards.size(), vgtidString);
          vgtid = buildVgtid(config.getKeyspace(), shards, gtids);
        }
        else {
          // If it's not current or empty, then it must be an actual vgtid
          vgtid = Vgtid.of(vgtidString);
        }
        LOGGER.info("VGTID '{}' is set to the GTID {} for keyspace: {} shard: {}",
                vgtid, vgtidString, config.getKeyspace(), shards);
      }
    }
    return vgtid;
  }

  /**
   * Get latest shard epoch map. If offset storage mode is enabled, then read the epoch that was set
   * by {@link io.debezium.connector.vitess.VitessConnectorTask#getConfigWithOffsets} for the task shard epoch map
   * property. If not then read it from the configs or get the shards from Vitess to initialize.
   *
   * @param config
   * @return
   */
  public static ShardEpochMap defaultShardEpochMap(VitessConnectorConfig config) {
    ShardEpochMap shardEpochMap;
    if (config.offsetStoragePerTask()) {
      // The epoch values are read or initialized to zero in VitessConnectorTask
      shardEpochMap = config.getVitessTaskShardEpochMap();
      LOGGER.info("ShardEpochMap '{}' is set for the keyspace: {}",
              shardEpochMap, config.getKeyspace());
    }
    else {
      if (!config.getShardEpochMap().isEmpty()) {
        shardEpochMap = ShardEpochMap.of(config.getShardEpochMap());
      }
      else if (config.getShard() == null || config.getShard().isEmpty()) {
        List<String> shards = new VitessMetadata(config).getShards();
        shardEpochMap = ShardEpochMap.init(shards);
      }
      else {
        List<String> shards = config.getShard();
        shardEpochMap = ShardEpochMap.init(shards);
      }
    }
    return shardEpochMap;
  }

  private static Topodata.TabletType toTopodataTabletType(VitessTabletType tabletType) {
    switch (tabletType) {
      case MASTER:
        return Topodata.TabletType.MASTER;
      case REPLICA:
        return Topodata.TabletType.REPLICA;
      case RDONLY:
        return Topodata.TabletType.RDONLY;
      default:
        LOGGER.warn("Unknown tabletType {}", tabletType);
        return null;
    }
  }
}
