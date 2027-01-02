/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.indexmanagement.transform

import com.nhaarman.mockitokotlin2.doReturn
import com.nhaarman.mockitokotlin2.mock
import com.nhaarman.mockitokotlin2.whenever
import org.opensearch.action.search.SearchResponse
import org.opensearch.common.unit.TimeValue
import org.opensearch.search.DocValueFormat
import org.opensearch.search.aggregations.Aggregation
import org.opensearch.search.aggregations.Aggregations
import org.opensearch.search.aggregations.bucket.composite.CompositeAggregation
import org.opensearch.search.aggregations.metrics.InternalSum
import org.opensearch.search.aggregations.metrics.ScriptedMetric
import org.opensearch.test.OpenSearchTestCase

class TransformSearchServiceTests : OpenSearchTestCase() {
    private val transform by lazy { randomTransform() }

    fun `test scripted metric without a result is written as null`() {
        val response = response(bucket("N", 4977L, scriptedMetric(null)))

        val docs = convert(response)

        assertEquals(1, docs.size)
        assertEquals("N", docs[0]["flag"])
        assertEquals(4977, (docs[0]["_doc_count"] as Number).toInt())
        assertTrue("A scripted metric without a result must be written as null", docs[0].containsKey(SCRIPTED_METRIC))
        assertNull(docs[0][SCRIPTED_METRIC])
    }

    fun `test scripted metric with a result is written`() {
        val response = response(bucket("Y", 23L, scriptedMetric(42.5)))

        val docs = convert(response)

        assertEquals(42.5, docs[0][SCRIPTED_METRIC])
    }

    fun `test buckets with and without a scripted metric result are converted independently`() {
        val response =
            response(
                bucket("Y", 23L, scriptedMetric(42.5)),
                bucket("N", 4977L, scriptedMetric(null)),
            )

        val docs = convert(response).associateBy { it["flag"] }

        assertEquals(setOf<Any?>("Y", "N"), docs.keys)
        assertEquals(42.5, docs["Y"]!![SCRIPTED_METRIC])
        assertTrue(docs["N"]!!.containsKey(SCRIPTED_METRIC))
        assertNull(docs["N"]!![SCRIPTED_METRIC])
        // the preview of the Dashboards takes the columns from the first row, so all rows need the same fields
        assertEquals(docs["Y"]!!.keys, docs["N"]!!.keys)
    }

    fun `test other aggregations of a bucket are written along with a scripted metric without a result`() {
        val sum = InternalSum("total", 3.5, DocValueFormat.RAW, emptyMap())
        val response = response(bucket("N", 2L, sum, scriptedMetric(null)))

        val docs = convert(response)

        assertEquals(3.5, docs[0]["total"])
        assertTrue(docs[0].containsKey(SCRIPTED_METRIC))
        assertNull(docs[0][SCRIPTED_METRIC])
    }

    private fun convert(response: SearchResponse): List<Map<String, Any?>> = TransformSearchService.convertResponse(
        transform = transform, searchResponse = response, waterMarkDocuments = false, targetIndexDateFieldMappings = emptyMap(),
    ).docsToIndex.map { it.sourceAsMap() }

    private fun scriptedMetric(result: Any?): ScriptedMetric {
        val metric: ScriptedMetric = mock()
        // an unstubbed aggregation() returns null, like a scripted metric whose script returns null
        whenever(metric.name).thenReturn(SCRIPTED_METRIC)
        if (result != null) whenever(metric.aggregation()).thenReturn(result)
        return metric
    }

    private fun bucket(flag: String, docCount: Long, vararg aggregations: Aggregation): CompositeAggregation.Bucket {
        val bucket: CompositeAggregation.Bucket = mock()
        whenever(bucket.key).thenReturn(mapOf<String, Any>("flag" to flag))
        whenever(bucket.docCount).thenReturn(docCount)
        whenever(bucket.aggregations).thenReturn(Aggregations(aggregations.toList()))
        return bucket
    }

    private fun response(vararg buckets: CompositeAggregation.Bucket): SearchResponse {
        val composite: CompositeAggregation = mock()
        whenever(composite.name).thenReturn(transform.id)
        whenever(composite.buckets).thenReturn(buckets.toList())
        return mock {
            on { aggregations } doReturn Aggregations(listOf(composite))
            on { took } doReturn TimeValue.timeValueMillis(1)
        }
    }

    companion object {
        private const val SCRIPTED_METRIC = "revenue_of_flagged_trips"
    }
}
