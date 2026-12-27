package br.com.ocartaxo.kokazero.metadata

import org.junit.jupiter.api.Test
import kotlin.test.assertEquals
import kotlin.test.assertNull

class InternalTopicManagerTest {

    @Test
    fun `resolveEffectiveReplicationFactor preserves full RF when all 3 brokers are live`() {
        assertEquals(
            3,
            InternalTopicManager.resolveEffectiveReplicationFactor(
                desiredReplicationFactor = 3,
                voterCount = 3,
                liveBrokerCount = 3,
            ),
        )
    }

    @Test
    fun `resolveEffectiveReplicationFactor degrades to RF=2 when 3-node cluster has quorum majority live`() {
        assertEquals(
            2,
            InternalTopicManager.resolveEffectiveReplicationFactor(
                desiredReplicationFactor = 3,
                voterCount = 3,
                liveBrokerCount = 2,
            ),
        )
    }

    @Test
    fun `resolveEffectiveReplicationFactor rejects creation below quorum majority on 3-node cluster`() {
        assertNull(
            InternalTopicManager.resolveEffectiveReplicationFactor(
                desiredReplicationFactor = 3,
                voterCount = 3,
                liveBrokerCount = 1,
            ),
        )
        assertNull(
            InternalTopicManager.resolveEffectiveReplicationFactor(
                desiredReplicationFactor = 3,
                voterCount = 3,
                liveBrokerCount = 0,
            ),
        )
    }

    @Test
    fun `resolveEffectiveReplicationFactor honors desired RF=1 even on 3-node cluster`() {
        assertEquals(
            1,
            InternalTopicManager.resolveEffectiveReplicationFactor(
                desiredReplicationFactor = 1,
                voterCount = 3,
                liveBrokerCount = 1,
            ),
        )
    }

    @Test
    fun `resolveEffectiveReplicationFactor handles 5-node cluster majority thresholds`() {
        assertNull(
            InternalTopicManager.resolveEffectiveReplicationFactor(
                desiredReplicationFactor = 3,
                voterCount = 5,
                liveBrokerCount = 2,
            ),
        )
        assertEquals(
            3,
            InternalTopicManager.resolveEffectiveReplicationFactor(
                desiredReplicationFactor = 3,
                voterCount = 5,
                liveBrokerCount = 3,
            ),
        )
        assertEquals(
            3,
            InternalTopicManager.resolveEffectiveReplicationFactor(
                desiredReplicationFactor = 3,
                voterCount = 5,
                liveBrokerCount = 5,
            ),
        )
        assertNull(
            InternalTopicManager.resolveEffectiveReplicationFactor(
                desiredReplicationFactor = 5,
                voterCount = 5,
                liveBrokerCount = 2,
            ),
        )
        assertEquals(
            3,
            InternalTopicManager.resolveEffectiveReplicationFactor(
                desiredReplicationFactor = 5,
                voterCount = 5,
                liveBrokerCount = 3,
            ),
        )
        assertEquals(
            4,
            InternalTopicManager.resolveEffectiveReplicationFactor(
                desiredReplicationFactor = 5,
                voterCount = 5,
                liveBrokerCount = 4,
            ),
        )
        assertEquals(
            5,
            InternalTopicManager.resolveEffectiveReplicationFactor(
                desiredReplicationFactor = 5,
                voterCount = 5,
                liveBrokerCount = 5,
            ),
        )
    }

    @Test
    fun `resolveEffectiveReplicationFactor handles 2-node cluster quorum`() {
        assertNull(
            InternalTopicManager.resolveEffectiveReplicationFactor(
                desiredReplicationFactor = 3,
                voterCount = 2,
                liveBrokerCount = 1,
            ),
        )
        assertEquals(
            2,
            InternalTopicManager.resolveEffectiveReplicationFactor(
                desiredReplicationFactor = 3,
                voterCount = 2,
                liveBrokerCount = 2,
            ),
        )
    }
}
