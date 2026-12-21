package com.planetscale.debezium.e2e

import com.fasterxml.jackson.databind.JsonNode
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.TestInstance
import org.junit.jupiter.api.fail
import java.nio.file.Files
import java.nio.file.Path
import java.time.Duration

/**
 * Runs the Kafka Connect package of the connector in a Connect worker, against a vtgate, and
 * checks the change events that arrive in Kafka.
 *
 * The unit tests have the upstream connector on their classpath, so they cannot see a class that
 * the packaging dropped, and they do not start a connector task. These tests do both.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class PackagedConnectorE2ETest {
  private lateinit var stack: ConnectStack

  @BeforeAll
  fun startStack() {
    val pluginDir = Path.of(System.getProperty("connector.plugin.dir") ?: error("connector.plugin.dir is not set"))
    check(Files.isDirectory(pluginDir.resolve("lib"))) { "No Kafka Connect package in $pluginDir, build it with assembleConnectLayout" }
    stack = ConnectStack(pluginDir)
    stack.start()
  }

  @AfterAll
  fun stopStack() {
    if (::stack.isInitialized) stack.close()
  }

  @Test
  fun `snapshots a table and then streams its changes`() {
    stack.sql("create table e2e_orders (id bigint primary key, note varchar(64))")
    stack.sql("insert into e2e_orders (id, note) values (1, 'one'), (2, 'two'), (3, 'three')")

    stack.createConnector(
      "e2e-initial",
      mapOf(
        "topic.prefix" to "initial",
        "snapshot.mode" to "initial",
        "table.include.list" to "$KEYSPACE.e2e_orders",
      ),
    )
    val topic = "initial.$KEYSPACE.e2e_orders"

    val snapshot = awaitRecords("e2e-initial", topic, 3)
    assertEquals(setOf(1L, 2L, 3L), snapshot.map { it.at("/after/id").asLong() }.toSet())
    assertRunning("e2e-initial")

    stack.sql("insert into e2e_orders (id, note) values (4, 'four')")
    stack.sql("update e2e_orders set note = 'FOUR' where id = 4")
    stack.sql("delete from e2e_orders where id = 4")

    val streamed = awaitRecords("e2e-initial", topic, 6).drop(3)
    assertEquals(listOf("c", "u", "d"), streamed.map { it.path("op").asText() })
    assertEquals("four", streamed[0].at("/after/note").asText())
    assertEquals("FOUR", streamed[1].at("/after/note").asText())
    assertEquals(4L, streamed[2].at("/before/id").asLong())
    assertRunning("e2e-initial")
  }

  @Test
  fun `runs with offsets stored per task`() {
    // With per-task offsets the task uses the metrics classes of the connector, not those of Debezium core
    stack.sql("create table e2e_per_task (id bigint primary key, note varchar(64))")
    stack.sql("insert into e2e_per_task (id, note) values (1, 'one'), (2, 'two')")

    stack.createConnector(
      "e2e-per-task",
      mapOf(
        "topic.prefix" to "pertask",
        "snapshot.mode" to "initial",
        "table.include.list" to "$KEYSPACE.e2e_per_task",
        "vitess.offset.storage.per.task" to "true",
        "vitess.offset.storage.task.key.gen" to "0",
        "vitess.prev.num.tasks" to "1",
      ),
    )
    val topic = "pertask.$KEYSPACE.e2e_per_task"

    val snapshot = awaitRecords("e2e-per-task", topic, 2)
    assertEquals(setOf(1L, 2L), snapshot.map { it.at("/after/id").asLong() }.toSet())

    stack.sql("insert into e2e_per_task (id, note) values (3, 'three')")
    val streamed = awaitRecords("e2e-per-task", topic, 3).last()
    assertEquals("c", streamed.path("op").asText())
    assertEquals(3L, streamed.at("/after/id").asLong())
    assertRunning("e2e-per-task")
  }

  @Test
  fun `initial_only copies the rows and does not stream, also after a restart`() {
    stack.sql("create table e2e_accounts (id bigint primary key, note varchar(64))")
    stack.sql("insert into e2e_accounts (id, note) values (1, 'one'), (2, 'two'), (3, 'three')")

    stack.createConnector(
      "e2e-initial-only",
      mapOf(
        "topic.prefix" to "initialonly",
        "snapshot.mode" to "initial_only",
        "table.include.list" to "$KEYSPACE.e2e_accounts",
      ),
    )
    val topic = "initialonly.$KEYSPACE.e2e_accounts"

    val snapshot = awaitRecords("e2e-initial-only", topic, 3)
    assertEquals(setOf(1L, 2L, 3L), snapshot.map { it.at("/after/id").asLong() }.toSet())
    assertEquals(listOf("r", "r", "r"), snapshot.map { it.path("op").asText() })
    assertEquals("last", snapshot.last().at("/source/snapshot").asText())

    // A change after the copy is not captured
    stack.sql("insert into e2e_accounts (id, note) values (4, 'four')")
    assertStaysAt("e2e-initial-only", topic, 3)

    // The completed snapshot is in the offset, so a restart does not copy the rows again
    stack.restartConnector("e2e-initial-only")
    assertStaysAt("e2e-initial-only", topic, 3)
  }

  @Test
  fun `a select override filters its table and leaves the other tables captured`() {
    stack.sql("create table e2e_filtered (id bigint primary key, note varchar(64))")
    stack.sql("create table e2e_plain (id bigint primary key, note varchar(64))")
    stack.sql("insert into e2e_filtered (id, note) values (1, 'low'), (5, 'low'), (6, 'high'), (7, 'high')")
    stack.sql("insert into e2e_plain (id, note) values (1, 'one'), (2, 'two')")

    // Tables of the other tests live in the same keyspace, leave them out. There is no include list
    // on purpose: that is the configuration in which a table that is created later is captured.
    stack.createConnector(
      "e2e-overrides",
      mapOf(
        "topic.prefix" to "overrides",
        "snapshot.mode" to "initial",
        "table.exclude.list" to "$KEYSPACE.e2e_orders,$KEYSPACE.e2e_accounts,$KEYSPACE.e2e_per_task",
        "snapshot.select.statement.overrides" to "$KEYSPACE.e2e_filtered",
        "snapshot.select.statement.overrides.$KEYSPACE.e2e_filtered" to "select * from e2e_filtered where id > 5",
      ),
    )

    val plain = awaitRecords("e2e-overrides", "overrides.$KEYSPACE.e2e_plain", 2)
    assertEquals(setOf(1L, 2L), plain.map { it.at("/after/id").asLong() }.toSet())
    val filtered = awaitRecords("e2e-overrides", "overrides.$KEYSPACE.e2e_filtered", 2)
    assertEquals(setOf(6L, 7L), filtered.map { it.at("/after/id").asLong() }.toSet())

    // The statement is the VStream filter of the table, so it applies to streamed changes too
    stack.sql("insert into e2e_filtered (id, note) values (2, 'low'), (8, 'high')")
    // A table that did not exist when the stream started is still captured
    stack.sql("create table e2e_late (id bigint primary key, note varchar(64))")
    stack.sql("insert into e2e_late (id, note) values (1, 'late')")

    val late = awaitRecords("e2e-overrides", "overrides.$KEYSPACE.e2e_late", 1)
    assertEquals("late", late.single().at("/after/note").asText())
    val filteredAfter = awaitRecords("e2e-overrides", "overrides.$KEYSPACE.e2e_filtered", 3)
    assertEquals(listOf(6L, 7L, 8L), filteredAfter.map { it.at("/after/id").asLong() }.sorted())
    assertStaysAt("e2e-overrides", "overrides.$KEYSPACE.e2e_filtered", 3)
    assertRunning("e2e-overrides")
  }

  /** Wait until a topic holds at least [count] change events, and fail early if the task fails. */
  private fun awaitRecords(connector: String, topic: String, count: Int, timeout: Duration = Duration.ofSeconds(90)): List<JsonNode> {
    val deadline = System.nanoTime() + timeout.toNanos()
    var records = emptyList<JsonNode>()
    while (System.nanoTime() < deadline) {
      val (state, trace) = stack.taskStatus(connector)
      if (state == "FAILED") fail("The task of $connector failed:\n$trace")
      records = stack.records(topic)
      if (records.size >= count) {
        assertEquals(count, records.size, "More change events than expected in $topic: $records")
        return records
      }
      Thread.sleep(POLL_INTERVAL.toMillis())
    }
    return fail(
      "Expected $count change events in $topic, got ${records.size} after ${timeout.seconds}s: $records\n" +
        "Task state: ${stack.taskStatus(connector).first}\nWorker log:\n${stack.workerLogTail()}",
    )
  }

  /** Check that no further change events arrive in a topic that holds [count] of them. */
  private fun assertStaysAt(connector: String, topic: String, count: Int) {
    Thread.sleep(SETTLE_TIME.toMillis())
    val (state, trace) = stack.taskStatus(connector)
    if (state == "FAILED") fail("The task of $connector failed:\n$trace")
    val records = stack.records(topic)
    assertEquals(count, records.size, "Unexpected change events in $topic: $records")
  }

  private fun assertRunning(connector: String) {
    val (state, trace) = stack.taskStatus(connector)
    assertEquals("RUNNING", state, "The task of $connector is not running: $trace")
  }

  private companion object {
    const val KEYSPACE = ConnectStack.KEYSPACE
    val POLL_INTERVAL: Duration = Duration.ofSeconds(1)

    // Longer than the offset flush interval of the worker, and long enough for a streamed change to arrive
    val SETTLE_TIME: Duration = Duration.ofSeconds(8)
  }
}
