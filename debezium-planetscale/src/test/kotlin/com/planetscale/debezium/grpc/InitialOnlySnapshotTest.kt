package com.planetscale.debezium.grpc

import binlogdata.Binlogdata
import binlogdata.Binlogdata.VEvent
import com.planetscale.debezium.mtls.TestCertificateAuthority
import com.planetscale.debezium.mtls.TlsUtils
import io.debezium.config.Configuration
import io.debezium.connector.vitess.Vgtid
import io.debezium.connector.vitess.VitessConnectorConfig
import io.debezium.connector.vitess.VitessDatabaseSchema
import io.debezium.connector.vitess.VitessTaskContext
import io.debezium.connector.vitess.connection.ReplicationMessage
import io.debezium.connector.vitess.connection.VStreamCopyCompletedEventException
import io.debezium.connector.vitess.connection.VitessReplicationConnection
import io.debezium.relational.CustomConverterRegistry
import io.debezium.relational.TableId
import io.debezium.schema.DefaultTopicNamingStrategy
import io.debezium.schema.SchemaNameAdjuster
import io.debezium.spi.topic.TopicNamingStrategy
import io.vitess.proto.Query
import java.nio.file.Files
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.atomic.AtomicReference
import kotlin.test.AfterTest
import kotlin.test.BeforeTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertIs
import kotlin.test.assertNull

/**
 * `snapshot.mode=initial_only`: the connection stops consuming the VStream once vtgate reports that
 * the copy has completed on all shards. Drives [VitessReplicationConnection.startStreaming] against
 * the mock vtgate, over TLS because the connection only opens secured channels.
 */
class InitialOnlySnapshotTest {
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

  private fun rawConfig(snapshotMode: String): Configuration = Configuration.create()
    .with("database.hostname", "localhost")
    .with("database.port", mockServer.port.toString())
    .with("database.user", "test-user")
    .with("database.password", "test-password")
    .with("vitess.keyspace", "test_ks")
    .with("topic.prefix", "test")
    .with("snapshot.mode", snapshotMode)
    .with(TlsUtils.TLS_CREDENTIAL_FILE, certs.clientKeystore.toAbsolutePath().toString())
    .with(TlsUtils.TLS_TRUST_FILE, certs.trustStore.toAbsolutePath().toString())
    .with(TlsUtils.TLS_CREDENTIAL_PASSWORD, certs.password)
    .build()

  private fun copyCompleted(keyspace: String = "", shard: String = ""): VEvent =
    VEvent.newBuilder()
      .setType(Binlogdata.VEventType.COPY_COMPLETED)
      .setKeyspace(keyspace)
      .setShard(shard)
      .build()

  private fun transaction(gtid: String, id: String): Array<VEvent> = VStreamEvents.insertTransaction(
    keyspace = "test_ks",
    shard = "0",
    table = "t1",
    gtid = gtid,
    fields = listOf("id" to Query.Type.INT64, "name" to Query.Type.VARCHAR),
    values = listOf(id, "name"),
  ).toTypedArray()

  /**
   * Stream what the mock vtgate has queued, starting with a copy, until [done] or an error.
   * Returns the error that the connection reported and the row changes it handed over.
   */
  private fun stream(snapshotMode: String, done: (List<ReplicationMessage>) -> Boolean): Pair<Throwable?, List<ReplicationMessage>> {
    val rawConfig = rawConfig(snapshotMode)
    val config = VitessConnectorConfig(rawConfig)
    // The cast is unchecked because create() returns a strategy for any type of data collection. The
    // default strategy names the topics of tables, as TableId, which is what the schema asks for.
    @Suppress("UNCHECKED_CAST")
    val schema = VitessDatabaseSchema(
      config,
      SchemaNameAdjuster.create(),
      DefaultTopicNamingStrategy.create(config) as TopicNamingStrategy<TableId>,
      CustomConverterRegistry(emptyList()),
      VitessTaskContext(rawConfig, config),
    )
    val rows = CopyOnWriteArrayList<ReplicationMessage>()
    val error = AtomicReference<Throwable>()
    val connection = VitessReplicationConnection(config, schema)
    try {
      // an empty gtid makes VStream copy the tables
      val vgtid = VitessReplicationConnection.buildVgtid("test_ks", listOf("0"), listOf(Vgtid.EMPTY_GTID))
      connection.startStreaming(vgtid, { message, _ -> if (!message.isTransactionalMessage) rows.add(message) }, error)
      val deadline = System.nanoTime() + 10_000_000_000L
      while (error.get() == null && !done(rows) && System.nanoTime() < deadline) {
        Thread.sleep(20)
      }
      // let anything that is still on its way arrive before the rows are counted
      Thread.sleep(200)
    } finally {
      connection.close()
    }
    return error.get() to rows.toList()
  }

  private fun enqueueCopyThenChange() {
    mockServer.enqueueEvents(*transaction("MySQL56/abc:1-10", "1"))
    // vtgate sends one COPY_COMPLETED per shard, then one without keyspace and shard
    mockServer.enqueueEvents(copyCompleted("test_ks", "0"), copyCompleted())
    mockServer.enqueueEvents(*transaction("MySQL56/abc:1-11", "2"))
  }

  @Test
  fun `initial_only stops consuming once the copy has completed on all shards`() {
    enqueueCopyThenChange()

    val (error, rows) = stream("initial_only") { false }

    assertIs<VStreamCopyCompletedEventException>(error)
    // the change that follows the copy is not handed over
    assertEquals(1, rows.size)
  }

  @Test
  fun `initial_only keeps consuming while the copy has completed on one shard only`() {
    mockServer.enqueueEvents(*transaction("MySQL56/abc:1-10", "1"))
    mockServer.enqueueEvents(copyCompleted("test_ks", "0"))
    mockServer.enqueueEvents(*transaction("MySQL56/abc:1-11", "2"))

    val (error, rows) = stream("initial_only") { it.size == 2 }

    assertNull(error)
    assertEquals(2, rows.size)
  }

  @Test
  fun `initial keeps consuming after the copy has completed`() {
    enqueueCopyThenChange()

    val (error, rows) = stream("initial") { it.size == 2 }

    assertNull(error)
    assertEquals(2, rows.size)
  }
}
