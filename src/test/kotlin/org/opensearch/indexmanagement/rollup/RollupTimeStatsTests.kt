/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.indexmanagement.rollup

import com.nhaarman.mockitokotlin2.any
import com.nhaarman.mockitokotlin2.doAnswer
import com.nhaarman.mockitokotlin2.doReturn
import com.nhaarman.mockitokotlin2.eq
import com.nhaarman.mockitokotlin2.mock
import com.nhaarman.mockitokotlin2.whenever
import kotlinx.coroutines.runBlocking
import org.opensearch.OpenSearchStatusException
import org.opensearch.action.DocWriteRequest
import org.opensearch.action.bulk.BulkItemResponse
import org.opensearch.action.bulk.BulkResponse
import org.opensearch.action.search.SearchResponse
import org.opensearch.cluster.service.ClusterService
import org.opensearch.common.settings.ClusterSettings
import org.opensearch.common.settings.Settings
import org.opensearch.common.unit.TimeValue
import org.opensearch.core.action.ActionListener
import org.opensearch.core.rest.RestStatus
import org.opensearch.indexmanagement.rollup.model.RollupStats
import org.opensearch.indexmanagement.rollup.model.incrementStats
import org.opensearch.indexmanagement.rollup.model.mergeStats
import org.opensearch.indexmanagement.rollup.settings.RollupSettings.Companion.ROLLUP_INGEST_BACKOFF_COUNT
import org.opensearch.indexmanagement.rollup.settings.RollupSettings.Companion.ROLLUP_INGEST_BACKOFF_MILLIS
import org.opensearch.indexmanagement.rollup.util.RollupFieldValueExpressionResolver
import org.opensearch.ingest.TestTemplateService
import org.opensearch.script.ScriptService
import org.opensearch.script.TemplateScript
import org.opensearch.search.aggregations.InternalAggregations
import org.opensearch.search.aggregations.bucket.composite.InternalComposite
import org.opensearch.test.OpenSearchTestCase
import org.opensearch.transport.client.Client

class RollupTimeStatsTests : OpenSearchTestCase() {
    fun `test index time adds the took of every bulk attempt`() {
        val scriptService: ScriptService = mock { doReturn(TestTemplateService.MockTemplateScript.Factory(TARGET)).whenever(this.mock).compile(any(), eq(TemplateScript.CONTEXT)) }
        RollupFieldValueExpressionResolver.registerServices(scriptService, mock(), mock())
        val bucket: InternalComposite.InternalBucket =
            mock {
                doReturn(mapOf<String, Any>("a" to "x")).whenever(this.mock).key
                doReturn(1L).whenever(this.mock).docCount
                doReturn(InternalAggregations.EMPTY).whenever(this.mock).aggregations
            }
        val composite: InternalComposite = mock { doReturn(listOf(bucket)).whenever(this.mock).buckets }
        val client = clientAnswering(rejectedBulk(tookInMillis = 3), BulkResponse(arrayOf(), 4))

        val result = runBlocking { indexer(client).indexRollups(randomRollup().copy(targetIndex = TARGET), composite) }

        assertTrue("indexRollups failed: $result", result is RollupIndexResult.Success)
        val stats = (result as RollupIndexResult.Success).stats
        assertEquals(7L, stats.indexTimeInMillis)
        assertEquals(0L, stats.searchTimeInMillis)
    }

    fun `test a search page adds its took to the search time`() {
        val metadata = randomRollupMetadata().copy(stats = RollupStats(1, 10, 1, indexTimeInMillis = 5, searchTimeInMillis = 7))
        val response: SearchResponse = mock { doReturn(TimeValue.timeValueMillis(4)).whenever(this.mock).took }
        val composite: InternalComposite = mock { doReturn(emptyList<InternalComposite.InternalBucket>()).whenever(this.mock).buckets }

        val stats = metadata.incrementStats(response, composite).stats

        assertEquals(11L, stats.searchTimeInMillis)
        assertEquals(5L, stats.indexTimeInMillis)
    }

    fun `test merged stats add the index and search times`() {
        val metadata = randomRollupMetadata().copy(stats = RollupStats(1, 10, 1, indexTimeInMillis = 5, searchTimeInMillis = 7))

        val merged = metadata.mergeStats(RollupStats(1, 10, 1, indexTimeInMillis = 3, searchTimeInMillis = 4)).stats

        assertEquals(8L, merged.indexTimeInMillis)
        assertEquals(11L, merged.searchTimeInMillis)
    }

    private fun rejectedBulk(tookInMillis: Long): BulkResponse {
        val rejection = OpenSearchStatusException("rejected", RestStatus.TOO_MANY_REQUESTS)
        val failure = BulkItemResponse.Failure(TARGET, "1", rejection, RestStatus.TOO_MANY_REQUESTS)
        return BulkResponse(arrayOf(BulkItemResponse(0, DocWriteRequest.OpType.INDEX, failure)), tookInMillis)
    }

    private fun clientAnswering(vararg responses: BulkResponse): Client {
        val pending = ArrayDeque(responses.toList())
        return mock {
            doAnswer { it.getArgument<ActionListener<BulkResponse>>(1).onResponse(pending.removeFirst()) }
                .whenever(this.mock).bulk(any(), any())
        }
    }

    private fun indexer(client: Client): RollupIndexer {
        val settings =
            Settings.builder()
                .put(ROLLUP_INGEST_BACKOFF_MILLIS.key, "1ms")
                .put(ROLLUP_INGEST_BACKOFF_COUNT.key, 1)
                .build()
        val clusterService: ClusterService =
            mock {
                doReturn(ClusterSettings(settings, setOf(ROLLUP_INGEST_BACKOFF_MILLIS, ROLLUP_INGEST_BACKOFF_COUNT)))
                    .whenever(this.mock).clusterSettings
            }
        return RollupIndexer(settings, clusterService, client)
    }

    private companion object {
        const val TARGET = "target"
    }
}
