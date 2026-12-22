package com.planetscale.debezium.grpc

import binlogdata.Binlogdata
import com.google.protobuf.ByteString
import com.planetscale.debezium.mtls.TestCertificateAuthority
import com.planetscale.debezium.mtls.TlsUtils
import io.debezium.config.Configuration
import io.debezium.connector.vitess.Vgtid
import io.debezium.connector.vitess.VitessConnectorConfig
import io.debezium.connector.vitess.VitessDatabaseSchema
import io.debezium.connector.vitess.VitessTaskContext
import io.debezium.connector.vitess.connection.VitessReplicationConnection
import io.debezium.relational.CustomConverterRegistry
import io.debezium.relational.TableId
import io.debezium.schema.DefaultTopicNamingStrategy
import io.debezium.schema.SchemaNameAdjuster
import io.debezium.spi.topic.TopicNamingStrategy
import io.vitess.proto.Query
import io.vitess.proto.Vtgate
import java.nio.file.Files
import java.util.concurrent.atomic.AtomicReference
import kotlin.test.AfterTest
import kotlin.test.BeforeTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertNull

/**
 * The filter that the connection builds from `table.include.list` and
 * `snapshot.select.statement.overrides` is what vtgate receives in the VStream request. Drives
 * [VitessReplicationConnection.startStreaming] against the mock vtgate, over TLS because the
 * connection only opens secured channels.
 */
class VStreamFilterRequestTest {
  private lateinit var certs: TestCertificateAuthority.CertBundle
  private lateinit var mockServer: MockVStreamServer

  @BeforeTest
  fun setUp() {
    certs = TestCertificateAuthority.generate()
    mockServer = MockVStreamServer(certs.buildServerCredentials()).start()
    // the answer to the lookup of the tables of the keyspace
    mockServer.executeResponse = tables("orders", "users")
  }

  @AfterTest
  fun tearDown() {
    mockServer.close()
    Files.walk(certs.dir).use { paths ->
      paths.sorted(Comparator.reverseOrder()).forEach { Files.deleteIfExists(it) }
    }
  }

  private fun tables(vararg names: String): Vtgate.ExecuteResponse {
    val result = Query.QueryResult.newBuilder()
    names.forEach { name ->
      result.addRows(Query.Row.newBuilder().addLengths(name.length.toLong()).setValues(ByteString.copyFromUtf8(name)))
    }
    return Vtgate.ExecuteResponse.newBuilder().setResult(result).build()
  }

  private fun rule(match: String, filter: String): Binlogdata.Rule =
    Binlogdata.Rule.newBuilder().setMatch(match).setFilter(filter).build()

  /** Start a stream with the given settings and return the request that the mock vtgate received. */
  private fun requestFor(vararg settings: Pair<String, String>): Vtgate.VStreamRequest {
    val builder = Configuration.create()
      .with("database.hostname", "localhost")
      .with("database.port", mockServer.port.toString())
      .with("database.user", "test-user")
      .with("database.password", "test-password")
      .with("vitess.keyspace", KEYSPACE)
      .with("topic.prefix", "test")
      .with(TlsUtils.TLS_CREDENTIAL_FILE, certs.clientKeystore.toAbsolutePath().toString())
      .with(TlsUtils.TLS_TRUST_FILE, certs.trustStore.toAbsolutePath().toString())
      .with(TlsUtils.TLS_CREDENTIAL_PASSWORD, certs.password)
    settings.forEach { (key, value) -> builder.with(key, value) }
    val rawConfig = builder.build()
    val config = VitessConnectorConfig(rawConfig)
    @Suppress("UNCHECKED_CAST")
    val schema = VitessDatabaseSchema(
      config,
      SchemaNameAdjuster.create(),
      DefaultTopicNamingStrategy.create(config) as TopicNamingStrategy<TableId>,
      CustomConverterRegistry(emptyList()),
      VitessTaskContext(rawConfig, config),
    )
    val error = AtomicReference<Throwable>()
    val connection = VitessReplicationConnection(config, schema)
    try {
      val vgtid = VitessReplicationConnection.buildVgtid(KEYSPACE, listOf("0"), listOf(Vgtid.EMPTY_GTID))
      connection.startStreaming(vgtid, { _, _ -> }, error)
      val deadline = System.nanoTime() + 10_000_000_000L
      while (mockServer.receivedRequests.isEmpty() && error.get() == null && System.nanoTime() < deadline) {
        Thread.sleep(20)
      }
    } finally {
      connection.close()
    }
    assertNull(error.get(), "the stream failed before vtgate received a request")
    return mockServer.receivedRequests.single()
  }

  @Test
  fun `a select override is sent as a rule, followed by a rule that matches all tables`() {
    val request = requestFor(
      OVERRIDES to "$KEYSPACE.orders",
      "$OVERRIDES.$KEYSPACE.orders" to "select * from orders where id > 10",
    )

    assertEquals(
      listOf(rule("orders", "select * from orders where id > 10"), rule("/.*", "")),
      request.filter.rulesList,
    )
  }

  @Test
  fun `a table include list is sent as one rule per table, with the select override of the table`() {
    val request = requestFor(
      "table.include.list" to "$KEYSPACE.orders,$KEYSPACE.users",
      OVERRIDES to "$KEYSPACE.orders",
      "$OVERRIDES.$KEYSPACE.orders" to "select * from orders where id > 10",
    )

    assertEquals(
      listOf(rule("orders", "select * from orders where id > 10"), rule("users", "select * from `users`")),
      request.filter.rulesList,
    )
  }

  @Test
  fun `no filter is sent without a table include list and select overrides`() {
    val request = requestFor()

    // vtgate only streams all the tables when the request has no filter at all: a filter without
    // rules matches no table
    assertFalse(request.hasFilter())
  }

  private companion object {
    const val KEYSPACE = "test_ks"
    const val OVERRIDES = "snapshot.select.statement.overrides"
  }
}
