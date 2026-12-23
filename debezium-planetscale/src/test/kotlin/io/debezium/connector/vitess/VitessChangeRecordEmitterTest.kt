/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.vitess

import binlogdata.Binlogdata
import com.google.protobuf.ByteString
import com.planetscale.debezium.grpc.VStreamEvents
import io.debezium.config.Configuration
import io.debezium.connector.vitess.connection.ReplicationMessage
import io.debezium.connector.vitess.connection.VStreamOutputMessageDecoder
import io.debezium.data.Envelope
import io.debezium.relational.CustomConverterRegistry
import io.debezium.schema.DefaultTopicNamingStrategy
import io.debezium.schema.SchemaNameAdjuster
import io.debezium.spi.topic.TopicNamingStrategy
import io.debezium.util.Clock
import io.vitess.proto.Query
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNotNull
import kotlin.test.assertNull

/** The operation of the rows that are received while `snapshot.mode=initial_only` copies the tables. */
internal class VitessChangeRecordEmitterTest {
  private val rawConfig: Configuration = Configuration.create()
    .with("vitess.keyspace", "test_ks")
    .with("topic.prefix", "test")
    .build()
  private val config = VitessConnectorConfig(rawConfig)

  // The cast is unchecked because create() returns a strategy for any type of data collection. The
  // default strategy names the topics of tables, as TableId, which is what the schema asks for.
  @Suppress("UNCHECKED_CAST")
  private val schema = VitessDatabaseSchema(
    config,
    SchemaNameAdjuster.create(),
    DefaultTopicNamingStrategy.create(config) as TopicNamingStrategy<io.debezium.relational.TableId>,
    CustomConverterRegistry(emptyList()),
    VitessTaskContext(rawConfig, config),
  )
  private val decoder = VStreamOutputMessageDecoder(schema).also {
    // the FIELD event registers the table in the schema
    it.processMessage(
      VStreamEvents.field("test_ks", "t1", listOf("id" to Query.Type.INT64, "name" to Query.Type.VARCHAR)),
      null,
      null,
      false,
    )
  }

  private fun row(values: List<String>): Query.Row =
    Query.Row.newBuilder()
      .setValues(ByteString.copyFromUtf8(values.joinToString("")))
      .addAllLengths(values.map { it.length.toLong() })
      .build()

  /** Decode a ROW event with one row change into the message that the emitter gets. */
  private fun decode(change: Binlogdata.RowChange): ReplicationMessage {
    val event = Binlogdata.VEvent.newBuilder()
      .setType(Binlogdata.VEventType.ROW)
      .setRowEvent(Binlogdata.RowEvent.newBuilder().setTableName("test_ks.t1").addRowChanges(change))
      .build()
    var decoded: ReplicationMessage? = null
    decoder.processMessage(event, { message, _ -> decoded = message }, null, false)
    return assertNotNull(decoded)
  }

  private fun emitter(message: ReplicationMessage, snapshot: Boolean) =
    VitessChangeRecordEmitter(VitessPartition("test", null), null, Clock.system(), config, schema, message, snapshot)

  private val insert = Binlogdata.RowChange.newBuilder().setAfter(row(listOf("1", "one"))).build()
  private val delete = Binlogdata.RowChange.newBuilder().setBefore(row(listOf("1", "one"))).build()

  @Test
  fun `insert is a create outside of a snapshot`() {
    val emitter = VitessChangeRecordEmitter(VitessPartition("test", null), null, Clock.system(), config, schema, decode(insert))
    assertEquals(Envelope.Operation.CREATE, emitter.operation)
  }

  @Test
  fun `insert is a read during a snapshot`() {
    val emitter = emitter(decode(insert), snapshot = true)
    assertEquals(Envelope.Operation.READ, emitter.operation)
    assertNull(emitter.oldColumnValues)
    assertEquals(listOf<Any?>(1L, "one"), emitter.newColumnValues.toList())
  }

  @Test
  fun `delete stays a delete during a snapshot`() {
    val emitter = emitter(decode(delete), snapshot = true)
    assertEquals(Envelope.Operation.DELETE, emitter.operation)
    assertEquals(listOf<Any?>(1L, "one"), emitter.oldColumnValues.toList())
    assertNull(emitter.newColumnValues)
  }
}
