/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.indexmanagement.transform.ppl

import com.nhaarman.mockitokotlin2.mock
import kotlinx.coroutines.runBlocking
import org.opensearch.action.ActionRequest
import org.opensearch.action.ActionType
import org.opensearch.common.io.stream.BytesStreamOutput
import org.opensearch.common.settings.Settings
import org.opensearch.common.xcontent.LoggingDeprecationHandler
import org.opensearch.common.xcontent.XContentType
import org.opensearch.core.action.ActionListener
import org.opensearch.core.action.ActionResponse
import org.opensearch.core.xcontent.NamedXContentRegistry
import org.opensearch.indexmanagement.indexstatemanagement.util.XCONTENT_WITHOUT_TYPE
import org.opensearch.indexmanagement.transform.model.Transform
import org.opensearch.indexmanagement.transform.randomTransform
import org.opensearch.indexmanagement.transform.toJsonString
import org.opensearch.search.SearchModule
import org.opensearch.search.aggregations.AggregatorFactories
import org.opensearch.test.OpenSearchTestCase
import org.opensearch.threadpool.ThreadPool
import org.opensearch.transport.client.node.NodeClient

class PplMetricDriftTests : OpenSearchTestCase() {
    private val registry = NamedXContentRegistry(SearchModule(Settings.EMPTY, emptyList()).namedXContents)
    private val call = "sum(bytes / 1024)"

    private fun explain(sources: String, stamp: Long = 1): String {
        val agg = """{"m":{"sum":{"script":{"source":"s","lang":"opensearch_compounded_script","params":{"SOURCES":$sources,"utcTimestamp":$stamp}}}}}"""
        return """{"calcite":{"logical":{"rels":[{"exprs":[]}]},"physical":{"rels":[{"sourceBuilder":{"size":0,"aggregations":$agg}}]}}}"""
    }

    // Answers the explain with a canned response, or fails it; counts the calls.
    private class PlanningClient(private val respond: () -> String) : NodeClient(Settings.EMPTY, mock<ThreadPool>()) {
        var calls = 0

        @Suppress("UNCHECKED_CAST")
        override fun <Request : ActionRequest, Response : ActionResponse> doExecute(
            action: ActionType<Response>,
            request: Request,
            listener: ActionListener<Response>,
        ) {
            calls++
            try {
                val out = BytesStreamOutput()
                out.writeString(respond())
                out.writeString("application/json")
                listener.onResponse(PplResponse(out.bytes().streamInput()) as Response)
            } catch (e: Exception) {
                listener.onFailure(e)
            }
        }
    }

    private fun parser(json: String) = XContentType.JSON.xContent().createParser(registry, LoggingDeprecationHandler.INSTANCE, json).also { it.nextToken() }

    // A transform as the PUT stores it: the planned aggregation (script and meta.ppl), parsed and stored like any transform.
    private fun stored(sources: String = "[0]"): Transform {
        val body = PplMetric.toJson(
            parseMap(randomTransform().toJsonString(XCONTENT_WITHOUT_TYPE)) + ("aggregations" to mapOf("kb" to PplMetric.extractAggregation("kb", call, explain(sources)))),
        )
        return Transform.parse(parser(body), "t", 1, 1)
    }

    private fun parseMap(json: String): Map<String, Any?> = parser(json).use { it.map() }

    private fun check(client: NodeClient, t: Transform): String? = runBlocking { PplMetric.checkDrift(client, registry, t) }

    fun `test a transform without a ppl metric is not planned at all`() {
        val client = PlanningClient { throw AssertionError("must not plan") }
        assertNull(check(client, randomTransform().copy(aggregations = AggregatorFactories.builder())))
        assertEquals(0, client.calls)
    }

    fun `test the same plan is no drift, even at a later planning time`() {
        val client = PlanningClient { explain("[0]", stamp = 99) }
        assertNull(check(client, stored()))
        assertEquals(1, client.calls)
    }

    fun `test a plan that changed is drift that names the metric and the fix`() {
        val msg = check(PlanningClient { explain("[1]") }, stored())!!
        assertTrue(msg, msg.contains("ppl metric [kb]") && msg.contains(call) && msg.contains("different aggregation") && msg.contains("PUT the transform again"))
    }

    fun `test a metric that no longer plans is drift with the reason, without a doubled prefix`() {
        val msg = check(PlanningClient { throw IllegalArgumentException("Field [bytes] not found.") }, stored())!!
        assertEquals("ppl metric [kb]: [$call] can no longer be planned: Field [bytes] not found.", msg)
    }

    // keyed and tdigest are spelled out by the explain; the transform's own parser may drop or add them. No false drift.
    fun `test a percentiles metric is no drift`() {
        val pct = """{"size":0,"aggregations":{"m":{"percentiles":{"field":"x","percents":[95.0],"keyed":true,"tdigest":{"compression":100.0}}}}}"""
        val json = """{"calcite":{"logical":{"rels":[{"exprs":[]}]},"physical":{"rels":[{"sourceBuilder":$pct}]}}}"""
        val body = PplMetric.toJson(
            parseMap(randomTransform().toJsonString(XCONTENT_WITHOUT_TYPE)) + ("aggregations" to mapOf("p" to PplMetric.extractAggregation("p", "percentile(x, 95)", json))),
        )
        assertNull(check(PlanningClient { json }, Transform.parse(parser(body), "t", 1, 1)))
    }
}
