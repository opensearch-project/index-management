/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.indexmanagement.transform.ppl

import com.nhaarman.mockitokotlin2.mock
import org.opensearch.OpenSearchStatusException
import org.opensearch.action.ActionRequest
import org.opensearch.action.ActionType
import org.opensearch.common.io.stream.BytesStreamOutput
import org.opensearch.common.settings.Settings
import org.opensearch.core.action.ActionListener
import org.opensearch.core.action.ActionResponse
import org.opensearch.core.rest.RestStatus
import org.opensearch.test.OpenSearchTestCase
import org.opensearch.threadpool.ThreadPool
import org.opensearch.transport.client.node.NodeClient

/** PplMetric.resolve: what the PUT does with the ppl entries of a transform body, against a fake SQL plugin. */
class PplMetricResolveTests : OpenSearchTestCase() {
    private fun explain(type: String = "sum") =
        """{"calcite":{"logical":{"rels":[{"exprs":[]}]},"physical":{"rels":[{"sourceBuilder":{"size":0,"aggregations":{"m":{"$type":{"field":"bytes"}}}}}]}}}"""

    private class FakeSql(private val respond: (Int) -> String) : NodeClient(Settings.EMPTY, mock<ThreadPool>()) {
        var calls = 0

        @Suppress("UNCHECKED_CAST")
        override fun <Request : ActionRequest, Response : ActionResponse> doExecute(
            action: ActionType<Response>,
            request: Request,
            listener: ActionListener<Response>,
        ) {
            val n = calls++
            try {
                val out = BytesStreamOutput()
                out.writeString(respond(n))
                out.writeString("application/json")
                listener.onResponse(PplResponse(out.bytes().streamInput()) as Response)
            } catch (e: Exception) {
                listener.onFailure(e)
            }
        }
    }

    private fun body(aggs: Map<String, Any?>, source: Any? = "src") =
        mapOf("transform" to mapOf("source_index" to source, "aggregations" to aggs))

    private class Result : ActionListener<Map<String, Any?>> {
        var ok: Map<String, Any?>? = null
        var err: Exception? = null
        override fun onResponse(r: Map<String, Any?>) {
            ok = r
        }
        override fun onFailure(e: Exception) {
            err = e
        }
    }

    private fun run(client: NodeClient, b: Map<String, Any?>) = Result().also { PplMetric.resolve(client, b, it) }

    @Suppress("UNCHECKED_CAST")
    private fun aggsOf(r: Result) = (r.ok!!["transform"] as Map<String, Any?>)["aggregations"] as Map<String, Map<String, Any?>>

    fun `test a body without ppl metrics, or without aggregations or a source, is returned as is`() {
        val client = FakeSql { throw AssertionError("must not plan") }
        val plain = body(mapOf("kb" to mapOf("sum" to mapOf("field" to "bytes"))))
        assertSame(plain, run(client, plain).ok)
        assertEquals(mapOf("x" to 1), run(client, mapOf("x" to 1)).ok)
        val noAggs = mapOf("transform" to mapOf("source_index" to "src"))
        assertSame(noAggs, run(client, noAggs).ok)
        val noSource = mapOf("transform" to mapOf("aggregations" to mapOf("kb" to mapOf("ppl" to "sum(bytes)"))))
        assertSame(noSource, run(client, noSource).ok)
        assertEquals(0, client.calls)
    }

    fun `test every ppl entry is planned and replaced by its aggregation, other entries are kept`() {
        val client = FakeSql { n -> explain(if (n == 0) "sum" else "max") }
        val plain = mapOf("sum" to mapOf("field" to "p"))
        val r = run(client, body(mapOf("a" to mapOf("ppl" to "sum(bytes)"), "b" to mapOf("ppl" to "max(bytes)"), "c" to plain)))
        assertNull(r.err)
        val aggs = aggsOf(r)
        assertEquals(2, client.calls)
        assertEquals(mapOf("field" to "bytes"), aggs["a"]!!["sum"])
        assertEquals(mapOf("field" to "bytes"), aggs["b"]!!["max"])
        assertEquals(mapOf("ppl" to "max(bytes)"), aggs["b"]!!["meta"])
        assertEquals(plain, aggs["c"])
    }

    fun `test a ppl metric that is not a string is a failure`() {
        val r = run(FakeSql { explain() }, body(mapOf("a" to mapOf("ppl" to 5))))
        assertTrue(r.err!!.message!!, r.err is IllegalArgumentException && r.err!!.message!!.contains("must be a string"))
    }

    fun `test a ppl metric next to an aggregation is a 400`() {
        val r = run(FakeSql { explain() }, body(mapOf("a" to mapOf("ppl" to "sum(bytes)", "sum" to mapOf("field" to "bytes")))))
        assertEquals(RestStatus.BAD_REQUEST, (r.err as OpenSearchStatusException).status())
    }

    fun `test a call that fails validation is a 400 and the SQL plugin is not asked`() {
        val client = FakeSql { throw AssertionError("must not plan") }
        val r = run(client, body(mapOf("a" to mapOf("ppl" to "sum(bytes) | head 1"))))
        assertEquals(RestStatus.BAD_REQUEST, (r.err as OpenSearchStatusException).status())
        assertEquals(0, client.calls)
    }

    fun `test a plan that cannot be lifted fails the whole body`() {
        val r = run(FakeSql { """{"calcite":{"logical":{},"physical":{"rels":[]}}}""" }, body(mapOf("a" to mapOf("ppl" to "sum(bytes)"))))
        assertTrue(r.err!!.message!!, r.err!!.message!!.contains("was not pushed down as a search"))
    }

    fun `test a failure of the SQL plugin is classified, a missing plugin is a 400`() {
        val missing = run(FakeSql { throw IllegalStateException("failed to find action [x] to execute") }, body(mapOf("a" to mapOf("ppl" to "sum(bytes)"))))
        assertEquals(RestStatus.BAD_REQUEST, (missing.err as OpenSearchStatusException).status())
        val bad = run(FakeSql { throw IllegalArgumentException("Field [nope] not found.") }, body(mapOf("a" to mapOf("ppl" to "sum(nope)"))))
        assertEquals(RestStatus.BAD_REQUEST, (bad.err as OpenSearchStatusException).status())
    }

    fun `test hasPplMetric sees a ppl text or a meta ppl, and nothing else`() {
        assertTrue(PplMetric.hasPplMetric(body(mapOf("a" to mapOf("ppl" to "sum(bytes)")))))
        assertTrue(PplMetric.hasPplMetric(body(mapOf("a" to mapOf("sum" to mapOf("field" to "b"), "meta" to mapOf("ppl" to "sum(b)"))))))
        assertFalse(PplMetric.hasPplMetric(body(mapOf("a" to mapOf("sum" to mapOf("field" to "b"))))))
        assertFalse(PplMetric.hasPplMetric(mapOf("transform" to "x")))
    }
}
