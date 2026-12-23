/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.vitess.connection

import binlogdata.Binlogdata
import io.debezium.DebeziumException
import io.debezium.config.Configuration
import io.debezium.connector.vitess.VitessConnectorConfig
import io.debezium.connector.vitess.VitessErrorHandler
import io.debezium.relational.RelationalDatabaseConnectorConfig
import io.grpc.Status
import io.grpc.StatusRuntimeException
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertIs
import kotlin.test.assertNull
import kotlin.test.assertTrue

internal class VitessReplicationConnectionTest {
  // quoteIdentifier is a non-static method on VitessReplicationConnection (mirroring
  // JdbcConnection#quoteIdentifier); construction is lightweight and does not open a channel.
  private fun connection(): VitessReplicationConnection =
    VitessReplicationConnection(VitessConnectorConfig(Configuration.create().build()), null)

  @Test fun quoteIdentifier_wrapsPlainNameInBackticks() {
    assertEquals("`my_keyspace`", connection().quoteIdentifier("my_keyspace"))
  }

  @Test fun quoteIdentifier_supportsKeyspaceWithHyphen() {
    // Hyphens make the bare identifier invalid in MySQL/Vitess SQL
    // (e.g. SHOW TABLES FROM <keyspace>), so the name must be backticked.
    assertEquals("`keyspace-with-hyphens`", connection().quoteIdentifier("keyspace-with-hyphens"))
  }

  @Test fun quoteIdentifier_supportsTableWithHyphen() {
    // VStream filter SQL ("select * from <table>") needs the same quoting so
    // hyphenated tables in tableIncludeList don't break rule construction.
    assertEquals("`table-with-hyphens`", connection().quoteIdentifier("table-with-hyphens"))
  }

  @Test fun quoteIdentifier_supportsTableWithEmbeddedBacktick() {
    // MySQL escapes an embedded backtick by doubling it, so `weird`name`
    // becomes `weird``name` once wrapped.
    assertEquals("`weird``name`", connection().quoteIdentifier("weird`name"))
  }

  private val keyspace = "test_keyspace"
  private val overrides = RelationalDatabaseConnectorConfig.SNAPSHOT_SELECT_STATEMENT_OVERRIDES_BY_TABLE.name()

  private fun connection(vararg settings: Pair<String, String>): VitessReplicationConnection {
    val builder = Configuration.create().with(VitessConnectorConfig.KEYSPACE, keyspace)
    settings.forEach { (key, value) -> builder.with(key, value) }
    return VitessReplicationConnection(VitessConnectorConfig(builder.build()), null)
  }

  private fun rule(match: String, filter: String): Binlogdata.Rule =
    Binlogdata.Rule.newBuilder().setMatch(match).setFilter(filter).build()

  /** The tables of the keyspace, and whether the connector asked vtgate for them. */
  private class Tables(private val names: List<String>) : java.util.function.Supplier<List<String>> {
    var queried = false
    override fun get(): List<String> {
      queried = true
      return names
    }
  }

  @Test fun snapshotSelectOverrides_emptyByDefault() {
    assertTrue(connection().snapshotSelectOverrides.isEmpty())
  }

  @Test fun buildFilter_hasNoRulesWithoutIncludeListAndOverrides() {
    val tables = Tables(listOf("t1", "t2"))

    // No rules: no filter is sent and vtgate streams all the tables.
    assertEquals(0, connection().buildFilter(tables).rulesCount)
    assertFalse(tables.queried)
  }

  @Test fun buildFilter_withIncludeListOnly_hasOneRulePerIncludedTable() {
    val connection = connection(
      RelationalDatabaseConnectorConfig.TABLE_INCLUDE_LIST.name() to "$keyspace.t1,$keyspace.t2",
    )

    val filter = connection.buildFilter(Tables(listOf("t1", "t2", "t3"))).build()
    assertEquals(listOf(rule("t1", "select * from `t1`"), rule("t2", "select * from `t2`")), filter.rulesList)
  }

  @Test fun buildFilter_withOverridesOnly_endsWithARuleThatMatchesAllTables() {
    val connection = connection(
      overrides to "$keyspace.t1",
      "$overrides.$keyspace.t1" to "select * from t1 where id > 10",
    )
    assertEquals(mapOf("t1" to "select * from t1 where id > 10"), connection.snapshotSelectOverrides)

    val tables = Tables(listOf("t1", "t2"))
    val filter = connection.buildFilter(tables).build()

    // The override comes first, because VStream uses the first rule that matches a table. The last
    // rule keeps all the other tables streamed as without a filter, including the tables that are
    // created after the VStream has started.
    assertEquals(
      listOf(rule("t1", "select * from t1 where id > 10"), rule("/.*", "")),
      filter.rulesList,
    )
    // The tables are looked up, to check that the table of the override exists.
    assertTrue(tables.queried)
  }

  @Test fun buildFilter_withOverridesOnly_rejectsAnOverrideForAMissingTable() {
    val connection = connection(
      overrides to "$keyspace.t1,$keyspace.t9",
      "$overrides.$keyspace.t1" to "select * from t1 where id > 10",
      "$overrides.$keyspace.t9" to "select * from t9 where id > 10",
    )

    // VStream would only reject the rule for t9 when it copies. When it only streams, the rule
    // would match nothing, without a sign that the override is not applied.
    val failure = assertFailsWith<DebeziumException> { connection.buildFilter(Tables(listOf("t1", "t2"))) }
    assertTrue("[t9]" in failure.message!!, failure.message)
    assertTrue(keyspace in failure.message!!, failure.message)
  }

  @Test fun buildFilter_withOverridesOnly_rejectsAnOverrideThatDiffersInCase() {
    val connection = connection(
      overrides to "$keyspace.Orders",
      "$overrides.$keyspace.Orders" to "select * from Orders where id > 10",
    )

    // The rule would not match the table orders, which would then be streamed without the filter.
    val failure = assertFailsWith<DebeziumException> { connection.buildFilter(Tables(listOf("orders"))) }
    assertTrue("[Orders]" in failure.message!!, failure.message)
  }

  @Test fun buildFilter_withOverridesAndIncludeList_respectsTheIncludeList() {
    val connection = connection(
      RelationalDatabaseConnectorConfig.TABLE_INCLUDE_LIST.name() to "$keyspace.t1,$keyspace.t2",
      overrides to "$keyspace.t2,$keyspace.t3",
      "$overrides.$keyspace.t2" to "select id, name from t2",
      "$overrides.$keyspace.t3" to "select * from t3 where id > 10",
    )

    // t3 exists and has an override but is not in the table include list, so it gets no rule and a
    // warning: the table is not captured, so nothing is streamed without its filter. There is no rule
    // that matches all the tables either: the include list restricts the VStream.
    val filter = connection.buildFilter(Tables(listOf("t1", "t2", "t3"))).build()
    assertEquals(
      listOf(rule("t1", "select * from `t1`"), rule("t2", "select id, name from t2")),
      filter.rulesList,
    )
  }

  @Test fun buildFilter_withOverridesAndIncludeList_rejectsAnOverrideThatDiffersInCase() {
    val connection = connection(
      RelationalDatabaseConnectorConfig.TABLE_INCLUDE_LIST.name() to "$keyspace.Orders",
      overrides to "$keyspace.Orders",
      "$overrides.$keyspace.Orders" to "select * from Orders where id > 10",
    )

    // The table include list matches without regard to case, so the table orders is captured, but
    // the override is looked up by its exact name and would not be applied to it.
    val failure = assertFailsWith<DebeziumException> { connection.buildFilter(Tables(listOf("orders"))) }
    assertTrue("[Orders]" in failure.message!!, failure.message)
  }

  @Test fun buildFilter_withOverridesAndIncludeList_rejectsAnOverrideForAMissingTable() {
    val connection = connection(
      RelationalDatabaseConnectorConfig.TABLE_INCLUDE_LIST.name() to "$keyspace.orders",
      overrides to "$keyspace.ordrs",
      "$overrides.$keyspace.ordrs" to "select * from ordrs where id > 10",
    )

    val failure = assertFailsWith<DebeziumException> { connection.buildFilter(Tables(listOf("orders"))) }
    assertTrue("[ordrs]" in failure.message!!, failure.message)
  }

  @Test fun buildFilter_withOverrides_rejectsAnEmptyTableList() {
    val settings = arrayOf(
      overrides to "$keyspace.t1",
      "$overrides.$keyspace.t1" to "select * from t1 where id > 10",
    )

    // The lookup of the tables returns an empty list when its query fails. With a table include
    // list there would then be no rules, no filter, and t1 would be streamed without its override.
    listOf(
      connection(*settings),
      connection(RelationalDatabaseConnectorConfig.TABLE_INCLUDE_LIST.name() to "$keyspace.t1", *settings),
    ).forEach { connection ->
      val failure = assertFailsWith<DebeziumException> { connection.buildFilter(Tables(emptyList())) }
      assertTrue("No tables were found" in failure.message!!, failure.message)
    }
  }

  @Test fun buildFilter_withIncludeListOnly_hasNoRulesForAnEmptyTableList() {
    val connection = connection(RelationalDatabaseConnectorConfig.TABLE_INCLUDE_LIST.name() to "$keyspace.t1")

    // Unchanged: without overrides there is nothing that a missing filter fails to keep out, and
    // the connector still drops the changes of the tables that are not included.
    assertEquals(0, connection.buildFilter(Tables(emptyList())).rulesCount)
  }

  @Test fun snapshotSelectOverrides_rejectAnOverrideForAnotherKeyspace() {
    val connection = connection(
      overrides to "test_keyspce.t1",
      "$overrides.test_keyspce.t1" to "select * from t1 where id > 10",
    )

    // A misspelled keyspace cannot be told apart from another keyspace. Ignoring the override
    // would leave t1 captured without its filter.
    val failure = assertFailsWith<DebeziumException> { connection.buildFilter(Tables(listOf("t1"))) }
    assertTrue("test_keyspce.t1" in failure.message!!, failure.message)
    assertTrue(keyspace in failure.message!!, failure.message)
  }

  @Test fun snapshotSelectOverrides_rejectAKeyspaceThatDiffersInCase() {
    val otherCase = keyspace.uppercase()
    val connection = connection(
      RelationalDatabaseConnectorConfig.TABLE_INCLUDE_LIST.name() to "$otherCase.orders",
      overrides to "$otherCase.orders",
      "$overrides.$otherCase.orders" to "select * from orders where id > 10",
    )

    // The table include list matches without regard to case, so orders is captured, and it would
    // be captured without its filter.
    val failure = assertFailsWith<DebeziumException> { connection.buildFilter(Tables(listOf("orders"))) }
    assertTrue("$otherCase.orders" in failure.message!!, failure.message)
  }

  @Test fun snapshotSelectOverrides_rejectAnOverrideWithoutAStatement() {
    // Debezium drops an override that has no statement property under exactly its name, with only
    // a warning. Both tables would then be captured without their filters.
    listOf(
      // a misspelled table in the name of the statement property
      connection(overrides to "$keyspace.orders", "$overrides.$keyspace.ordres" to "select * from orders where id > 10"),
      // the statement property without the keyspace
      connection(overrides to "$keyspace.orders", "$overrides.orders" to "select * from orders where id > 10"),
      // the same with a table include list, which gives the table a rule without the filter
      connection(
        RelationalDatabaseConnectorConfig.TABLE_INCLUDE_LIST.name() to "$keyspace.orders",
        overrides to "$keyspace.orders",
        "$overrides.$keyspace.ordres" to "select * from orders where id > 10",
      ),
    ).forEach { connection ->
      val failure = assertFailsWith<DebeziumException> { connection.buildFilter(Tables(listOf("orders"))) }
      assertTrue("$overrides.$keyspace.orders" in failure.message!!, failure.message)
    }
  }

  @Test fun snapshotSelectOverrides_rejectAStatementThatIsNotListed() {
    // Debezium ignores a statement property for a table that is not in the list, without a log.
    val connection = connection("$overrides.$keyspace.orders" to "select * from orders where id > 10")

    val failure = assertFailsWith<DebeziumException> { connection.buildFilter(Tables(listOf("orders"))) }
    assertTrue("$overrides.$keyspace.orders" in failure.message!!, failure.message)
  }

  @Test fun snapshotSelectOverrides_ignoreAnEmptyList() {
    // An empty property, from a config template for example, is not an override
    listOf(
      connection(overrides to ""),
      connection(overrides to " "),
      connection(RelationalDatabaseConnectorConfig.TABLE_INCLUDE_LIST.name() to "$keyspace.t1", overrides to ""),
    ).forEach { connection ->
      assertTrue(connection.snapshotSelectOverrides.isEmpty())
    }
    assertEquals(0, connection(overrides to "").buildFilter(Tables(listOf("t1"))).rulesCount)
    assertEquals(
      listOf(rule("t1", "select * from `t1`")),
      connection(RelationalDatabaseConnectorConfig.TABLE_INCLUDE_LIST.name() to "$keyspace.t1", overrides to "")
        .buildFilter(Tables(listOf("t1"))).build().rulesList,
    )
  }

  @Test fun snapshotSelectOverrides_ignoreBlankEntriesInTheList() {
    // Debezium skips the blank entry that a stray comma leaves in the list
    listOf("$keyspace.t1, ", "$keyspace.t1,", ",$keyspace.t1").forEach { list ->
      val connection = connection(overrides to list, "$overrides.$keyspace.t1" to "select * from t1 where id > 10")
      assertEquals(mapOf("t1" to "select * from t1 where id > 10"), connection.snapshotSelectOverrides, list)
    }

    val connection = connection(
      overrides to "$keyspace.t1,,$keyspace.t2",
      "$overrides.$keyspace.t1" to "select * from t1 where id > 10",
      "$overrides.$keyspace.t2" to "select * from t2 where id > 20",
    )
    assertEquals(
      mapOf("t1" to "select * from t1 where id > 10", "t2" to "select * from t2 where id > 20"),
      connection.snapshotSelectOverrides,
    )
  }

  @Test fun snapshotSelectOverrides_rejectAStatementWithAnEmptyList() {
    // An empty list with a leftover statement property is still a mismatch
    val connection = connection(overrides to "", "$overrides.$keyspace.t1" to "select * from t1 where id > 10")
    assertFailsWith<DebeziumException> { connection.buildFilter(Tables(listOf("t1"))) }
  }

  @Test fun buildFilter_withOverrides_anEmptyTableListIsRetried() {
    val connection = connection(
      overrides to "$keyspace.t1",
      "$overrides.$keyspace.t1" to "select * from t1 where id > 10",
    )

    // The lookup of the tables also comes back empty during an outage of vtgate or the tablets,
    // which the connector has to recover from. The error handler retries a gRPC failure that it
    // finds among the causes.
    val failure = assertFailsWith<DebeziumException> { connection.buildFilter(Tables(emptyList())) }
    val cause = assertIs<StatusRuntimeException>(failure.cause)
    assertEquals(Status.Code.UNAVAILABLE, cause.status.code)
    assertTrue(Retries().isRetried(failure))
  }

  @Test fun buildFilter_withOverrides_aMissingTableIsNotRetried() {
    val connection = connection(
      overrides to "$keyspace.t9",
      "$overrides.$keyspace.t9" to "select * from t9 where id > 10",
    )

    // A mistake in the configuration does not go away by retrying
    val failure = assertFailsWith<DebeziumException> { connection.buildFilter(Tables(listOf("t1"))) }
    assertNull(failure.cause)
    assertFalse(Retries().isRetried(failure))
  }

  /** Whether the error handler of the connector restarts the task after a failure. */
  private inner class Retries :
    VitessErrorHandler(VitessConnectorConfig(Configuration.create().with(VitessConnectorConfig.KEYSPACE, keyspace).build()), null, null) {
    fun isRetried(failure: Throwable): Boolean = isRetriable(failure)
  }

  @Test fun snapshotSelectOverrides_rejectAStatementThatIsNotListedNextToAValidOverride() {
    val connection = connection(
      overrides to "$keyspace.t1",
      "$overrides.$keyspace.t1" to "select * from t1 where id > 10",
      "$overrides.$keyspace.t2" to "select * from t2 where id > 20",
    )

    val failure = assertFailsWith<DebeziumException> { connection.buildFilter(Tables(listOf("t1", "t2"))) }
    assertTrue("$overrides.$keyspace.t2" in failure.message!!, failure.message)
    assertFalse("$overrides.$keyspace.t1" in failure.message!!, failure.message)
  }

  @Test fun snapshotSelectOverrides_rejectATableThatIsListedWithAndWithoutItsKeyspace() {
    val connection = connection(
      overrides to "$keyspace.t1,t1",
      "$overrides.$keyspace.t1" to "select * from t1 where id > 10",
      "$overrides.t1" to "select * from t1 where id > 20",
    )

    // One of the two statements would replace the other
    val failure = assertFailsWith<DebeziumException> { connection.buildFilter(Tables(listOf("t1"))) }
    assertTrue("more than one" in failure.message!!, failure.message)
  }

  @Test fun snapshotSelectOverrides_rejectAnEmptyStatement() {
    listOf("", " ").forEach { statement ->
      val connection = connection(overrides to "$keyspace.t1", "$overrides.$keyspace.t1" to statement)

      // An empty statement would be sent as a rule without a filter
      val failure = assertFailsWith<DebeziumException> { connection.buildFilter(Tables(listOf("t1"))) }
      assertTrue("$overrides.$keyspace.t1" in failure.message!!, failure.message)
    }
  }

  @Test fun buildFilter_rejectsAStatementThatSelectsFromATableWithAKeyspace() {
    // The way the Debezium documentation writes these statements, which VStream does not accept
    listOf(
      "select * from $keyspace.t1 where id > 10",
      "SELECT * FROM `$keyspace`.`t1` WHERE id > 10",
      "select * from $keyspace . t1",
    ).forEach { statement ->
      val connection = connection(overrides to "$keyspace.t1", "$overrides.$keyspace.t1" to statement)

      val failure = assertFailsWith<DebeziumException>(statement) { connection.buildFilter(Tables(listOf("t1"))) }
      assertTrue("without the keyspace" in failure.message!!, failure.message)
    }
  }

  @Test fun buildFilter_rejectsAStatementThatSelectsFromAnotherTable() {
    listOf("select * from t2 where id > 10", "select * from T1 where id > 10").forEach { statement ->
      val connection = connection(overrides to "$keyspace.t1", "$overrides.$keyspace.t1" to statement)

      // While it copies, VStream would send the rows of the other table as rows of t1
      val failure = assertFailsWith<DebeziumException>(statement) { connection.buildFilter(Tables(listOf("t1", "t2"))) }
      assertTrue("It has to select from t1" in failure.message!!, failure.message)
    }
  }

  @Test fun buildFilter_acceptsAStatementThatSelectsFromItsTable() {
    listOf(
      "select * from t1",
      "SELECT id, name FROM `t1` WHERE id > 10",
      "select * from`t1`where id > 10",
      // a column that is named from has to be quoted, and is not the FROM of the statement
      "select id, `from`, `to` from t1",
      "select id, `from` from `t1`",
      "select id, `from` from t1 where `to` = 'x'",
      "select `to`, `from` from t1",
      // a column with a name that ends in from is not the FROM of the statement either
      "select id, valid_from from t1",
      "select *\n  from t1\n  where name = 'from x.y'",
    ).forEach { statement ->
      val connection = connection(overrides to "$keyspace.t1", "$overrides.$keyspace.t1" to statement)

      val filter = connection.buildFilter(Tables(listOf("t1"))).build()
      assertEquals(listOf(rule("t1", statement), rule("/.*", "")), filter.rulesList, statement)
    }
  }

  @Test fun buildFilter_rejectsAStatementWithoutAFrom() {
    // The last one has no space before its FROM, which is then taken for a quoted column
    listOf("select * form t1 where id > 10", "select 1", "t1", "select `id`from t1").forEach { statement ->
      val connection = connection(overrides to "$keyspace.t1", "$overrides.$keyspace.t1" to statement)

      // VStream cannot parse it, which it does not always report when the stream starts
      val failure = assertFailsWith<DebeziumException>(statement) { connection.buildFilter(Tables(listOf("t1"))) }
      assertTrue("has no FROM" in failure.message!!, failure.message)
    }
  }
}
