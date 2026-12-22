/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.indexmanagement.transform

import com.nhaarman.mockitokotlin2.any
import com.nhaarman.mockitokotlin2.doAnswer
import com.nhaarman.mockitokotlin2.doReturn
import com.nhaarman.mockitokotlin2.mock
import com.nhaarman.mockitokotlin2.whenever
import kotlinx.coroutines.runBlocking
import org.opensearch.OpenSearchStatusException
import org.opensearch.action.DocWriteRequest
import org.opensearch.action.bulk.BulkItemResponse
import org.opensearch.action.bulk.BulkResponse
import org.opensearch.action.index.IndexRequest
import org.opensearch.action.search.SearchResponse
import org.opensearch.cluster.ClusterState
import org.opensearch.cluster.routing.RoutingTable
import org.opensearch.cluster.service.ClusterService
import org.opensearch.common.settings.ClusterSettings
import org.opensearch.common.settings.Settings
import org.opensearch.common.unit.TimeValue
import org.opensearch.core.action.ActionListener
import org.opensearch.core.rest.RestStatus
import org.opensearch.indexmanagement.transform.model.TransformStats
import org.opensearch.indexmanagement.transform.settings.TransformSettings.Companion.TRANSFORM_JOB_INDEX_BACKOFF_COUNT
import org.opensearch.indexmanagement.transform.settings.TransformSettings.Companion.TRANSFORM_JOB_INDEX_BACKOFF_MILLIS
import org.opensearch.indexmanagement.transform.util.TransformContext
import org.opensearch.search.aggregations.Aggregations
import org.opensearch.search.aggregations.bucket.composite.CompositeAggregation
import org.opensearch.test.OpenSearchTestCase
import org.opensearch.transport.client.Client

class TransformTimeStatsTests : OpenSearchTestCase() {
    fun `test index time adds the took of every bulk attempt`() {
        val client = clientAnswering(rejectedBulk(tookInMillis = 3), BulkResponse(arrayOf(), 4))
        val context = TransformContext(mock()).apply { setTargetDateFieldMappings(emptyMap()) }

        val indexTime = runBlocking { indexer(client).index(TARGET, listOf(IndexRequest(TARGET).id("1").source(mapOf("a" to 1))), context) }

        assertEquals(7L, indexTime)
    }

    fun `test a search page takes its search time from the took`() {
        val transform = randomTransform()
        val composite: CompositeAggregation =
            mock {
                doReturn(transform.id).whenever(this.mock).name
                doReturn(emptyList<CompositeAggregation.Bucket>()).whenever(this.mock).buckets
                doReturn(null).whenever(this.mock).afterKey()
            }
        val response: SearchResponse =
            mock {
                doReturn(Aggregations(listOf(composite))).whenever(this.mock).aggregations
                doReturn(TimeValue.timeValueMillis(7)).whenever(this.mock).took
            }

        val result = TransformSearchService.convertResponse(transform, response, targetIndexDateFieldMappings = emptyMap())

        assertEquals(7L, result.stats.searchTimeInMillis)
        assertEquals(0L, result.stats.indexTimeInMillis)
    }

    fun `test merged stats add the index and search times`() {
        val metadata = randomTransformMetadata().copy(stats = TransformStats(1, 10, 1, indexTimeInMillis = 5, searchTimeInMillis = 7))

        val merged = metadata.mergeStats(TransformStats(1, 10, 1, indexTimeInMillis = 3, searchTimeInMillis = 4)).stats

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

    private fun indexer(client: Client): TransformIndexer {
        val settings =
            Settings.builder()
                .put(TRANSFORM_JOB_INDEX_BACKOFF_MILLIS.key, "1ms")
                .put(TRANSFORM_JOB_INDEX_BACKOFF_COUNT.key, 1)
                .build()
        val routingTable: RoutingTable = mock { doReturn(true).whenever(this.mock).hasIndex(TARGET) }
        val state: ClusterState = mock { doReturn(routingTable).whenever(this.mock).routingTable }
        val clusterService: ClusterService =
            mock {
                doReturn(ClusterSettings(settings, setOf(TRANSFORM_JOB_INDEX_BACKOFF_MILLIS, TRANSFORM_JOB_INDEX_BACKOFF_COUNT)))
                    .whenever(this.mock).clusterSettings
                doReturn(state).whenever(this.mock).state()
            }
        return TransformIndexer(settings, clusterService, client)
    }

    private companion object {
        const val TARGET = "target"
    }
}
