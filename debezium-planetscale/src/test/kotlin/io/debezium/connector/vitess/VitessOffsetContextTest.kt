/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.vitess

import io.debezium.config.Configuration
import kotlin.test.BeforeTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue

/** The snapshot completion that `snapshot.mode=initial_only` stores in the offset. */
internal class VitessOffsetContextTest {
  private val vgtidJson =
    """[{"keyspace":"test_ks","shard":"-80","gtid":"MySQL56/a790d864-9ba1-11ea-99f6-0242ac11000a:1-1513","table_p_ks":[]}]"""

  private lateinit var loader: VitessOffsetContext.Loader
  private lateinit var offsetContext: VitessOffsetContext

  @BeforeTest
  fun setUp() {
    val config = Configuration.create()
      .with("vitess.keyspace", "test_ks")
      .with("topic.prefix", "test")
      .build()
    loader = VitessOffsetContext.Loader(VitessConnectorConfig(config))
    offsetContext = load(mapOf(SourceInfo.VGTID_KEY to vgtidJson))
  }

  private fun load(offset: Map<String, Any>): VitessOffsetContext = loader.load(offset) as VitessOffsetContext

  @Test
  fun `snapshot completion is not stored without a snapshot`() {
    assertFalse(offsetContext.isSnapshotRunning)
    assertFalse(offsetContext.isSnapshotCompleted)
    // the offset of another snapshot mode is not one of a snapshot that was interrupted
    assertFalse(offsetContext.isSnapshotInterrupted)
    assertFalse(offsetContext.offset.containsKey(VitessOffsetContext.SNAPSHOT_COMPLETED_KEY))
  }

  @Test
  fun `snapshot completion is stored in the offset`() {
    offsetContext.preSnapshotStart(false)
    assertTrue(offsetContext.isSnapshotRunning)
    assertFalse(offsetContext.isSnapshotCompleted)
    assertEquals(false, offsetContext.offset[VitessOffsetContext.SNAPSHOT_COMPLETED_KEY])

    offsetContext.preSnapshotCompletion()
    assertEquals(true, offsetContext.offset[VitessOffsetContext.SNAPSHOT_COMPLETED_KEY])

    offsetContext.postSnapshotCompletion()
    assertFalse(offsetContext.isSnapshotRunning)
    assertTrue(offsetContext.isSnapshotCompleted)
    assertEquals(true, offsetContext.offset[VitessOffsetContext.SNAPSHOT_COMPLETED_KEY])
  }

  @Test
  fun `snapshot completion is loaded from the offset`() {
    val completed = load(mapOf(SourceInfo.VGTID_KEY to vgtidJson, VitessOffsetContext.SNAPSHOT_COMPLETED_KEY to true))
    assertTrue(completed.isSnapshotCompleted)
    assertFalse(completed.isSnapshotInterrupted)
    assertFalse(completed.isSnapshotRunning)

    val notCompleted = load(mapOf(SourceInfo.VGTID_KEY to vgtidJson, VitessOffsetContext.SNAPSHOT_COMPLETED_KEY to false))
    assertFalse(notCompleted.isSnapshotCompleted)
    assertTrue(notCompleted.isSnapshotInterrupted)

    // an offset that went through a converter that stores strings
    val asString = load(mapOf(SourceInfo.VGTID_KEY to vgtidJson, VitessOffsetContext.SNAPSHOT_COMPLETED_KEY to "false"))
    assertFalse(asString.isSnapshotCompleted)
    assertTrue(asString.isSnapshotInterrupted)
  }
}
