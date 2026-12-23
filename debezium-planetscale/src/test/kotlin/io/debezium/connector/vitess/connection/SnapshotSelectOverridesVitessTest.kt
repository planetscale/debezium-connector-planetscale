/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.vitess.connection

import binlogdata.Binlogdata
import com.planetscale.debezium.vitess.VitessTestContainer
import io.debezium.config.Configuration
import io.debezium.connector.vitess.VitessConnectorConfig
import io.grpc.ManagedChannelBuilder
import io.grpc.stub.StreamObserver
import io.vitess.proto.Vtgate
import io.vitess.proto.grpc.VitessGrpc
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.BeforeAll
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.atomic.AtomicReference
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNull
import kotlin.test.assertTrue

/**
 * Sends the filter that the connection builds for `snapshot.select.statement.overrides` to a real
 * vtgate, to check what VStream does with it: the override filters its table, and the other tables
 * are streamed as without a filter, including a table that is created after the VStream has started.
 */
internal class SnapshotSelectOverridesVitessTest {
  companion object {
    private const val KEYSPACE = VitessTestContainer.DEFAULT_KEYSPACE
    private lateinit var vitess: VitessTestContainer

    @JvmStatic
    @BeforeAll
    fun startVitess() {
      vitess = VitessTestContainer()
      vitess.start()
      exec("create table so_filtered (id bigint primary key, name varchar(32))")
      exec("create table so_other (id bigint primary key)")
      exec("insert into so_filtered values " + (1..10).joinToString(",") { "($it, 'copied')" })
      exec("insert into so_other values (1), (2), (3)")
    }

    @JvmStatic
    @AfterAll
    fun stopVitess() {
      if (::vitess.isInitialized) vitess.stop()
    }

    private fun exec(sql: String) {
      vitess.jdbcConnection().use { conn -> conn.createStatement().use { it.execute(sql) } }
    }
  }

  /** A row that VStream sent: its table, the id of its after image (before image for a delete), and whether it is a delete. */
  private data class Row(val table: String, val id: Long, val delete: Boolean = false)

  private fun rows(event: Binlogdata.VEvent): List<Row> =
    event.rowEvent.rowChangesList.map { change ->
      val image = if (change.hasAfter()) change.after else change.before
      val id = image.values.substring(0, image.getLengths(0).toInt()).toStringUtf8().toLong()
      Row(event.rowEvent.tableName.substringAfter('.'), id, delete = !change.hasAfter())
    }

  private fun await(what: String, condition: () -> Boolean) {
    val deadline = System.nanoTime() + 30_000_000_000L
    while (!condition()) {
      assertTrue(System.nanoTime() < deadline, "Timed out waiting for $what")
      Thread.sleep(50)
    }
  }

  @Test
  fun `override filters its table and the other tables are streamed as without a filter`() {
    val overrides = "snapshot.select.statement.overrides"
    val config = VitessConnectorConfig(
      Configuration.create()
        .with("vitess.keyspace", KEYSPACE)
        .with("topic.prefix", "test")
        .with(overrides, "$KEYSPACE.so_filtered")
        .with("$overrides.$KEYSPACE.so_filtered", "select * from so_filtered where id > 5")
        .build(),
    )
    val filter = VitessReplicationConnection(config, null)
      // the tables of the keyspace are only used to check that the table of the override exists
      .buildFilter { listOf("so_filtered") }
      .build()

    val received = CopyOnWriteArrayList<Row>()
    val copyCompleted = AtomicReference(false)
    val error = AtomicReference<Throwable>()
    val channel = ManagedChannelBuilder.forAddress(vitess.host, vitess.grpcPort).usePlaintext().build()
    try {
      // an empty gtid makes VStream copy the tables before it streams the changes
      val request = Vtgate.VStreamRequest.newBuilder()
        .setVgtid(
          Binlogdata.VGtid.newBuilder().addShardGtids(
            Binlogdata.ShardGtid.newBuilder().setKeyspace(KEYSPACE).setShard("0").setGtid(""),
          ),
        )
        .setFilter(filter)
        .build()
      VitessGrpc.newStub(channel).vStream(
        request,
        object : StreamObserver<Vtgate.VStreamResponse> {
          override fun onNext(response: Vtgate.VStreamResponse) {
            response.eventsList.forEach { event ->
              when (event.type) {
                Binlogdata.VEventType.ROW -> received.addAll(rows(event))
                // the last COPY_COMPLETED event has no keyspace and shard
                Binlogdata.VEventType.COPY_COMPLETED -> if (event.keyspace.isEmpty()) copyCompleted.set(true)
                else -> {}
              }
            }
          }

          override fun onError(t: Throwable) {
            error.set(t)
          }

          override fun onCompleted() {}
        },
      )

      await("the copy to complete") { copyCompleted.get() || error.get() != null }
      assertNull(error.get())
      val copied = received.toList()
      assertEquals((6L..10L).toList(), copied.filter { it.table == "so_filtered" }.map { it.id }.sorted())
      assertEquals(listOf(1L, 2L, 3L), copied.filter { it.table == "so_other" }.map { it.id }.sorted())

      // The override also filters the changes that are streamed.
      exec("insert into so_filtered values (0, 'filtered out'), (100, 'streamed')")
      // A change is streamed when the override selects the row before or after the change. So the
      // update that moves a row out of what the override selects is still streamed, as an update
      // with both images, and the changes to that row that follow are not.
      exec("update so_filtered set id = -100 where id = 100")
      exec("update so_filtered set name = 'not streamed' where id = -100")
      // A table that is created after the VStream has started is streamed too.
      exec("create table so_late (id bigint primary key)")
      exec("insert into so_late values (1)")
      // This change is the last one, wait for it.
      exec("insert into so_other values (4)")
      await("the changes to be streamed") { Row("so_other", 4) in received || error.get() != null }
      assertNull(error.get())

      val streamed = received.toList() - copied.toSet()
      assertEquals(
        listOf(Row("so_filtered", -100), Row("so_filtered", 100), Row("so_late", 1), Row("so_other", 4)),
        streamed.sortedWith(compareBy({ it.table }, { it.id })),
      )
    } finally {
      channel.shutdownNow()
    }
  }
}
