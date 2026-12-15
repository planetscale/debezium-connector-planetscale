/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.vitess.connection

import binlogdata.Binlogdata
import io.debezium.config.Configuration
import io.debezium.connector.vitess.VitessConnectorConfig
import io.debezium.relational.RelationalDatabaseConnectorConfig
import kotlin.test.Test
import kotlin.test.assertEquals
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

  @Test fun snapshotSelectOverrides_emptyByDefault() {
    assertTrue(connection().snapshotSelectOverrides.isEmpty())
  }

  @Test fun snapshotSelectOverrides_replaceTheRuleOfTheTable() {
    val connection = connection(
      overrides to "$keyspace.t1",
      "$overrides.$keyspace.t1" to "select * from t1 where id > 10",
    )

    val selectOverrides = connection.snapshotSelectOverrides
    assertEquals(mapOf("t1" to "select * from t1 where id > 10"), selectOverrides)

    // Without a table include list all the tables get a rule, otherwise only t1 would be streamed.
    val filter = connection.buildFilter(listOf("t1", "t2"), selectOverrides).build()
    assertEquals(
      listOf(rule("t1", "select * from t1 where id > 10"), rule("t2", "select * from `t2`")),
      filter.rulesList,
    )
  }

  @Test fun snapshotSelectOverrides_respectTheTableIncludeList() {
    val connection = connection(
      RelationalDatabaseConnectorConfig.TABLE_INCLUDE_LIST.name() to "$keyspace.t1,$keyspace.t2",
      overrides to "$keyspace.t2,$keyspace.t3",
      "$overrides.$keyspace.t2" to "select id, name from t2",
      "$overrides.$keyspace.t3" to "select * from t3 where id > 10",
    )

    // t3 has an override but is not in the table include list, so it gets no rule.
    val filter = connection.buildFilter(listOf("t1", "t2", "t3"), connection.snapshotSelectOverrides).build()
    assertEquals(
      listOf(rule("t1", "select * from `t1`"), rule("t2", "select id, name from t2")),
      filter.rulesList,
    )
  }

  @Test fun snapshotSelectOverrides_ignoreOtherKeyspaces() {
    val connection = connection(
      overrides to "other_keyspace.t1",
      "$overrides.other_keyspace.t1" to "select * from t1 where id > 10",
    )

    assertTrue(connection.snapshotSelectOverrides.isEmpty())
  }
}
