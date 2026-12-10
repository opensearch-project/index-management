/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.indexmanagement.indexstatemanagement

import org.opensearch.Version
import org.opensearch.cluster.metadata.AliasMetadata
import org.opensearch.cluster.metadata.IndexMetadata
import org.opensearch.indexmanagement.IndexManagementIndices
import org.opensearch.test.OpenSearchTestCase

class IndexStateManagementHistoryTests : OpenSearchTestCase() {
    private val now = 1_000_000_000L
    private val retention = 1_000L
    private val old = now - retention - 1

    fun `test old history index with another alias is deleted`() {
        val index = historyIndex("history-000001", old, "some-other-alias")

        val toDelete = IndexStateManagementHistory.getIndicesToDelete(listOf(index), now, retention, historyEnabled = true)

        assertEquals(listOf("history-000001"), toDelete)
    }

    fun `test old history index without aliases is deleted`() {
        val index = historyIndex("history-000001", old)

        val toDelete = IndexStateManagementHistory.getIndicesToDelete(listOf(index), now, retention, historyEnabled = true)

        assertEquals(listOf("history-000001"), toDelete)
    }

    fun `test write index is kept while history is enabled`() {
        val writeIndex = historyIndex("history-000002", old, IndexManagementIndices.HISTORY_WRITE_INDEX_ALIAS, "some-other-alias")
        val rolledOver = historyIndex("history-000001", old, "some-other-alias")

        val toDelete =
            IndexStateManagementHistory.getIndicesToDelete(listOf(rolledOver, writeIndex), now, retention, historyEnabled = true)

        assertEquals(listOf("history-000001"), toDelete)
    }

    fun `test write index is deleted when history is disabled`() {
        val writeIndex = historyIndex("history-000001", old, IndexManagementIndices.HISTORY_WRITE_INDEX_ALIAS)

        val toDelete = IndexStateManagementHistory.getIndicesToDelete(listOf(writeIndex), now, retention, historyEnabled = false)

        assertEquals(listOf("history-000001"), toDelete)
    }

    fun `test index within the retention period is kept`() {
        val index = historyIndex("history-000001", now - retention, "some-other-alias")

        val toDelete = IndexStateManagementHistory.getIndicesToDelete(listOf(index), now, retention, historyEnabled = true)

        assertEquals(emptyList<String>(), toDelete)
    }

    private fun historyIndex(name: String, creationDate: Long, vararg aliases: String): IndexMetadata {
        val builder =
            IndexMetadata.builder(name)
                .settings(settings(Version.CURRENT))
                .numberOfShards(1)
                .numberOfReplicas(0)
                .creationDate(creationDate)
        aliases.forEach { builder.putAlias(AliasMetadata.builder(it)) }
        return builder.build()
    }
}
