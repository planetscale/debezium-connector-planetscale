package io.debezium.connector.vitess

import binlogdata.Binlogdata
import binlogdata.Binlogdata.VEvent
import com.planetscale.debezium.grpc.MockVStreamServer
import com.planetscale.debezium.grpc.VStreamEvents
import com.planetscale.debezium.mtls.TestCertificateAuthority
import com.planetscale.debezium.mtls.TlsUtils
import io.debezium.DebeziumException
import io.debezium.config.Configuration
import io.debezium.connector.base.ChangeEventQueue
import io.debezium.connector.base.DefaultQueueProvider
import io.debezium.connector.common.DebeziumHeaderProducer
import io.debezium.connector.vitess.connection.VitessReplicationConnection
import io.debezium.pipeline.DataChangeEvent
import io.debezium.pipeline.ErrorHandler
import io.debezium.pipeline.EventDispatcher
import io.debezium.pipeline.source.spi.ChangeEventSource
import io.debezium.relational.CustomConverterRegistry
import io.debezium.relational.TableId
import io.debezium.schema.SchemaNameAdjuster
import io.debezium.spi.topic.TopicNamingStrategy
import io.debezium.util.Clock
import io.vitess.proto.Query
import io.vitess.proto.Vtgate
import java.nio.file.Files
import java.time.Duration
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicReference
import kotlin.concurrent.thread
import kotlin.test.AfterTest
import kotlin.test.BeforeTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertIs
import kotlin.test.assertNull
import kotlin.test.assertTrue
import org.apache.kafka.connect.data.Struct
import org.apache.kafka.connect.source.SourceRecord

/**
 * `snapshot.mode=initial_only`: runs [VitessStreamingChangeEventSource.execute] with the event
 * dispatcher, the queue and the replication connection that the task uses, against the mock vtgate.
 * The tests look at the VGTID that vtgate is asked to stream from and at the records, with their
 * offsets, that end up in the queue.
 */
class InitialOnlyExecuteTest {
  private lateinit var certs: TestCertificateAuthority.CertBundle
  private lateinit var mockServer: MockVStreamServer

  @BeforeTest
  fun setUp() {
    certs = TestCertificateAuthority.generate()
    mockServer = MockVStreamServer(certs.buildServerCredentials()).start()
  }

  @AfterTest
  fun tearDown() {
    mockServer.close()
    Files.walk(certs.dir).use { paths ->
      paths.sorted(Comparator.reverseOrder()).forEach { Files.deleteIfExists(it) }
    }
  }

  private class Run(
    val records: List<SourceRecord>,
    val error: Throwable?,
    val requests: List<Vtgate.VStreamRequest>,
    /** whether execute() returned by itself, before it was told to stop */
    val returned: Boolean,
  ) {
    val rows: List<SourceRecord> get() = records.filter { it.topic().startsWith("test.$KEYSPACE.") }

    /** keyspace and shard are left out: the VGTID of the request, as "shard=gtid+number of table PKs" */
    val requestedVgtid: List<String>
      get() = requests.single().vgtid.shardGtidsList.map { "${it.shard}=${it.gtid}+${it.tablePKsCount}" }
  }

  /**
   * Run execute() with the stored [offset], if any, until it returns or, when it keeps consuming,
   * until [done] and whatever was still on its way has arrived. By default it is done when vtgate
   * has received the request.
   */
  private fun execute(
    snapshotMode: String = "initial_only",
    offset: Map<String, Any>? = null,
    properties: Map<String, String> = emptyMap(),
    done: (List<SourceRecord>) -> Boolean = { mockServer.receivedRequests.isNotEmpty() },
  ): Run {
    val builder = Configuration.create()
      .with("database.hostname", "localhost")
      .with("database.port", mockServer.port.toString())
      .with("database.user", "test-user")
      .with("database.password", "test-password")
      .with("vitess.keyspace", KEYSPACE)
      // without a stored offset, the connector asks vtgate for the shards unless they are configured
      .with("vitess.shard", "0")
      .with("topic.prefix", "test")
      .with("snapshot.mode", snapshotMode)
      .with("poll.interval.ms", "10")
      .with(TlsUtils.TLS_CREDENTIAL_FILE, certs.clientKeystore.toAbsolutePath().toString())
      .with(TlsUtils.TLS_TRUST_FILE, certs.trustStore.toAbsolutePath().toString())
      .with(TlsUtils.TLS_CREDENTIAL_PASSWORD, certs.password)
    properties.forEach { (key, value) -> builder.with(key, value) }
    val rawConfig = builder.build()
    val config = VitessConnectorConfig(rawConfig)

    // The cast is unchecked because the configured strategy is created by reflection, for any type
    // of data collection. The one of this connector names the topics of tables, as TableId.
    @Suppress("UNCHECKED_CAST")
    val topicNamingStrategy = config.getTopicNamingStrategy(VitessConnectorConfig.TOPIC_NAMING_STRATEGY) as TopicNamingStrategy<TableId>
    val schemaNameAdjuster = config.schemaNameAdjuster()
    val taskContext = VitessTaskContext(rawConfig, config)
    val schema = VitessDatabaseSchema(config, schemaNameAdjuster, topicNamingStrategy, CustomConverterRegistry(emptyList()), taskContext)
    val queue = ChangeEventQueue.Builder<DataChangeEvent>()
      .pollInterval(config.pollInterval)
      .pollDispatchInterval(config.pollDispatchInterval)
      .maxBatchSize(config.maxBatchSize)
      .maxQueueSize(config.maxQueueSize)
      .queueProvider(DefaultQueueProvider<DataChangeEvent>().apply { configure(mapOf("max.queue.size" to config.maxQueueSize.toString())) })
      .loggingContextSupplier { taskContext.configureLoggingContext("test") }
      .build()
    val error = AtomicReference<Throwable>()
    // The task's handler hands the error to the queue, which throws it on the next poll
    val errorHandler = object : ErrorHandler(VitessConnector::class.java, config, queue, null) {
      override fun setProducerThrowable(producerThrowable: Throwable) {
        error.compareAndSet(null, producerThrowable)
      }
    }
    val dispatcher = EventDispatcher<VitessPartition, TableId>(
      config,
      topicNamingStrategy,
      schema,
      queue,
      Filters(config).tableFilter(),
      { record -> DataChangeEvent(record) },
      VitessEventMetadataProvider(),
      VitessHeartbeatFactory().getScheduledHeartbeat(config, null, null, queue),
      schemaNameAdjuster,
      DebeziumHeaderProducer(taskContext),
    )
    val source = VitessStreamingChangeEventSource(
      dispatcher,
      errorHandler,
      Clock.system(),
      schema,
      config,
      VitessReplicationConnection(config, schema),
    )

    val running = AtomicBoolean(true)
    val context = object : ChangeEventSource.ChangeEventSourceContext {
      override fun isPaused() = false
      override fun isRunning() = running.get()
      override fun resumeStreaming() = Unit
      override fun waitSnapshotCompletion() = Unit
      override fun streamingPaused() = Unit
      override fun waitStreamingPaused() = Unit
    }
    val offsetContext = offset?.let { VitessOffsetContext.Loader(config).load(it) }
    val worker = thread(name = "execute") {
      try {
        source.execute(context, VitessPartition("test", null), offsetContext)
      } catch (e: Throwable) {
        error.compareAndSet(null, e)
      }
    }

    val records = mutableListOf<SourceRecord>()
    fun poll() = queue.poll().forEach { records.add(it.record) }
    val deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos()
    while (worker.isAlive && !done(records) && System.nanoTime() < deadline) {
      poll()
    }
    // let anything that is still on its way arrive
    val settled = System.nanoTime() + Duration.ofMillis(500).toNanos()
    while (System.nanoTime() < settled) {
      poll()
    }
    val returned = !worker.isAlive
    running.set(false)
    worker.join(5_000)
    assertFalse(worker.isAlive, "execute() did not stop")
    poll()
    schema.close()
    return Run(records, error.get(), mockServer.receivedRequests.toList(), returned)
  }

  /** for a run that is expected to stop consuming by itself */
  private val untilItReturns: (List<SourceRecord>) -> Boolean = { false }

  private fun shardGtid(shard: String, gtid: String, copying: String? = null): Binlogdata.ShardGtid {
    val shardGtid = Binlogdata.ShardGtid.newBuilder().setKeyspace(KEYSPACE).setShard(shard).setGtid(gtid)
    if (copying != null) {
      // the last primary key that was copied of the table that is being copied
      shardGtid.addTablePKs(
        Binlogdata.TableLastPK.newBuilder()
          .setTableName(copying)
          .setLastpk(
            Query.QueryResult.newBuilder()
              .addFields(Query.Field.newBuilder().setName("id").setType(Query.Type.INT64))
              .addRows(Query.Row.newBuilder().addLengths(1).setValues(com.google.protobuf.ByteString.copyFromUtf8("1"))),
          ),
      )
    }
    return shardGtid.build()
  }

  private fun vgtid(vararg shardGtids: Binlogdata.ShardGtid): VEvent = VEvent.newBuilder()
    .setType(Binlogdata.VEventType.VGTID)
    .setVgtid(Binlogdata.VGtid.newBuilder().addAllShardGtids(shardGtids.toList()))
    .build()

  /** the offset that the connector stores for [vgtid], as the offset store hands it back */
  private fun offset(vgtid: VEvent, snapshotCompleted: Boolean?): Map<String, Any> {
    val offset = mutableMapOf<String, Any>(SourceInfo.VGTID_KEY to Vgtid.of(vgtid.vgtid).toString())
    if (snapshotCompleted != null) {
      offset[VitessOffsetContext.SNAPSHOT_COMPLETED_KEY] = snapshotCompleted
    }
    return offset
  }

  /** one transaction with one row of [table], as VStream sends it while it copies when [copying] */
  private fun row(table: String, id: String, gtid: String, copying: Boolean = true): Array<VEvent> = arrayOf(
    vgtid(shardGtid("0", gtid, if (copying) table else null)),
    VStreamEvents.begin(),
    VStreamEvents.field(KEYSPACE, table, listOf("id" to Query.Type.INT64, "name" to Query.Type.VARCHAR)),
    VStreamEvents.row(KEYSPACE, table, listOf(id, "name")),
    VStreamEvents.commit(),
  )

  private fun copyCompleted(shard: String? = null): VEvent = VEvent.newBuilder()
    .setType(Binlogdata.VEventType.COPY_COMPLETED)
    .setKeyspace(if (shard == null) "" else KEYSPACE)
    .setShard(shard ?: "")
    .build()

  private fun SourceRecord.id(): Long = (value() as Struct).getStruct("after").getInt64("id")

  private fun SourceRecord.snapshot(): String? = (value() as Struct).getStruct("source").getString("snapshot")

  private fun SourceRecord.snapshotCompleted(): Any? = sourceOffset()[VitessOffsetContext.SNAPSHOT_COMPLETED_KEY]

  @Test
  fun `copies the tables, completes the snapshot with the last row and returns`() {
    mockServer.enqueueEvents(*row("t1", "1", "MySQL56/abc:1-10"))
    mockServer.enqueueEvents(*row("t1", "2", "MySQL56/abc:1-10"))
    // vtgate sends one COPY_COMPLETED per shard, then one without keyspace and shard
    mockServer.enqueueEvents(copyCompleted("0"), copyCompleted())
    // a change that is made after the copy
    mockServer.enqueueEvents(*row("t1", "3", "MySQL56/abc:1-11", copying = false))

    val run = execute(done = untilItReturns)

    assertNull(run.error)
    assertTrue(run.returned)
    assertEquals(listOf(1L, 2L), run.rows.map { it.id() })
    assertEquals(run.rows, run.records)
    assertEquals(listOf<String?>("true", "last"), run.rows.map { it.snapshot() })
    assertEquals(listOf<Any?>(false, true), run.rows.map { it.snapshotCompleted() })
  }

  @Test
  fun `restart without an offset copies from the start`() {
    val run = execute()

    assertNull(run.error)
    assertEquals(listOf(Vgtid.EMPTY_GTID), run.requests.single().vgtid.shardGtidsList.map { it.gtid })
  }

  @Test
  fun `restart after the snapshot has completed does not consume the VStream`() {
    val run = execute(offset = offset(vgtid(shardGtid("0", "MySQL56/abc:1-10")), snapshotCompleted = true))

    assertNull(run.error)
    assertTrue(run.returned)
    assertTrue(run.requests.isEmpty())
    assertTrue(run.records.isEmpty())
  }

  @Test
  fun `restart in the middle of a table resumes the copy of that table`() {
    val run = execute(offset = offset(vgtid(shardGtid("0", "MySQL56/abc:1-10", copying = "t1")), snapshotCompleted = false))

    assertNull(run.error)
    assertEquals(listOf("0=MySQL56/abc:1-10+1"), run.requestedVgtid)
  }

  @Test
  fun `restart between two tables copies the shard again`() {
    // The copy of the first table is done, so it is no longer in the VGTID, and the second table
    // is not in it yet. With this VGTID, VStream would only stream changes.
    mockServer.enqueueEvents(*row("t1", "1", "MySQL56/abc:1-12"))
    mockServer.enqueueEvents(*row("t2", "7", "MySQL56/abc:1-12"))
    mockServer.enqueueEvents(copyCompleted("0"), copyCompleted())

    val run = execute(offset = offset(vgtid(shardGtid("0", "MySQL56/abc:1-10")), snapshotCompleted = false), done = untilItReturns)

    assertNull(run.error)
    assertEquals(listOf("0=+0"), run.requestedVgtid)
    assertTrue(run.returned)
    assertEquals(listOf(1L, 7L), run.rows.map { it.id() })
    assertEquals(listOf<Any?>(false, true), run.rows.map { it.snapshotCompleted() })
  }

  @Test
  fun `restart copies again the shards that have no table in the offset, and resumes the others`() {
    // vtgate only reports the completion of the copy on all shards when each shard of the request
    // has reported its own, and a shard that only has a position does not copy
    val stored = vgtid(shardGtid("-80", "MySQL56/abc:1-10"), shardGtid("80-", "MySQL56/def:1-20", copying = "t1"))

    val run = execute(offset = offset(stored, snapshotCompleted = false))

    assertNull(run.error)
    assertEquals(listOf("-80=+0", "80-=MySQL56/def:1-20+1"), run.requestedVgtid)
  }

  @Test
  fun `offset of another snapshot mode that has nothing to copy does not consume the VStream`() {
    val run = execute(offset = offset(vgtid(shardGtid("0", "MySQL56/abc:1-10")), snapshotCompleted = null))

    assertNull(run.error)
    assertTrue(run.returned)
    assertTrue(run.requests.isEmpty())
    assertTrue(run.records.isEmpty())
  }

  @Test
  fun `offset of another snapshot mode that was stored in the middle of a copy is resumed in the same way`() {
    // snapshot.mode=initial does not store whether its snapshot has completed
    val stored = vgtid(shardGtid("-80", "MySQL56/abc:1-10"), shardGtid("80-", "MySQL56/def:1-20", copying = "t1"))

    val run = execute(offset = offset(stored, snapshotCompleted = null))

    assertNull(run.error)
    assertEquals(listOf("-80=+0", "80-=MySQL56/def:1-20+1"), run.requestedVgtid)
  }

  @Test
  fun `sends nothing ahead of the row that is held back`() {
    // The last row is held back until the next one, and has the offset to resume from. A record
    // that is sent in the meantime would store an offset that is past the row that is held back.
    mockServer.enqueueEvents(*row("t1", "1", "MySQL56/abc:1-10"))
    mockServer.enqueueEvents(VStreamEvents.heartbeat())
    mockServer.enqueueEvents(vgtid(shardGtid("0", "MySQL56/abc:1-11", copying = "t1")), VStreamEvents.ddl("alter table t1 add column c int"))
    mockServer.enqueueEvents(*row("t1", "2", "MySQL56/abc:1-11"))
    mockServer.enqueueEvents(VStreamEvents.heartbeat())

    val run = execute(
      properties = mapOf(
        "provide.transaction.metadata" to "true",
        "heartbeat.interval.ms" to "1",
        "include.schema.changes" to "true",
      ),
      done = { it.isNotEmpty() },
    )

    assertNull(run.error)
    assertFalse(run.returned)
    assertEquals(listOf(1L), run.rows.map { it.id() })
    assertEquals(run.rows.map { it.topic() }, run.records.map { it.topic() })
  }

  @Test
  fun `skips the rows of a table that is not captured`() {
    mockServer.enqueueEvents(*row("t1", "1", "MySQL56/abc:1-10"))
    mockServer.enqueueEvents(*row("t2", "7", "MySQL56/abc:1-10"))
    mockServer.enqueueEvents(*row("t1", "2", "MySQL56/abc:1-10"))
    mockServer.enqueueEvents(copyCompleted("0"), copyCompleted())

    val run = execute(properties = mapOf("table.exclude.list" to "$KEYSPACE.t2"), done = untilItReturns)

    assertNull(run.error)
    assertTrue(run.returned)
    assertEquals(listOf("test.$KEYSPACE.t1" to 1L, "test.$KEYSPACE.t1" to 2L), run.rows.map { it.topic() to it.id() })
    assertEquals(listOf<Any?>(false, true), run.rows.map { it.snapshotCompleted() })
  }

  @Test
  fun `is rejected with offsets that are stored per task`() {
    val run = execute(
      properties = mapOf(
        "vitess.offset.storage.per.task" to "true",
        "vitess.offset.storage.task.key.gen" to "0",
        "vitess.task.key" to "task0_1_0",
        "vitess.total.tasks" to "1",
        "vitess.prev.num.tasks" to "1",
      ),
    )

    val error = assertIs<DebeziumException>(run.error)
    assertEquals("snapshot.mode=initial_only is not supported with vitess.offset.storage.per.task", error.message)
    assertTrue(run.returned)
    assertTrue(run.requests.isEmpty())
  }

  @Test
  fun `initial streams from the position of the offset, with transaction metadata`() {
    mockServer.enqueueEvents(*row("t1", "3", "MySQL56/abc:1-11", copying = false))

    val run = execute(
      snapshotMode = "initial",
      offset = offset(vgtid(shardGtid("0", "MySQL56/abc:1-10")), snapshotCompleted = null),
      properties = mapOf("provide.transaction.metadata" to "true"),
      done = { it.size >= 3 },
    )

    assertNull(run.error)
    assertEquals(listOf("0=MySQL56/abc:1-10+0"), run.requestedVgtid)
    assertEquals(listOf(3L), run.rows.map { it.id() })
    assertEquals(listOf("test.transaction", "test.$KEYSPACE.t1", "test.transaction"), run.records.map { it.topic() })
    assertNull(run.rows.single().snapshot())
  }

  private companion object {
    const val KEYSPACE = "test_ks"
  }
}
