/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.indexmanagement.transform.resthandler

import com.nhaarman.mockitokotlin2.mock
import org.opensearch.action.ActionRequest
import org.opensearch.action.ActionType
import org.opensearch.common.io.stream.BytesStreamOutput
import org.opensearch.common.settings.Settings
import org.opensearch.common.xcontent.XContentType
import org.opensearch.core.action.ActionListener
import org.opensearch.core.action.ActionResponse
import org.opensearch.core.common.bytes.BytesArray
import org.opensearch.core.rest.RestStatus
import org.opensearch.core.xcontent.NamedXContentRegistry
import org.opensearch.indexmanagement.indexstatemanagement.util.XCONTENT_WITHOUT_TYPE
import org.opensearch.indexmanagement.transform.action.index.IndexTransformAction
import org.opensearch.indexmanagement.transform.action.index.IndexTransformRequest
import org.opensearch.indexmanagement.transform.ppl.PplAction
import org.opensearch.indexmanagement.transform.ppl.PplMetric
import org.opensearch.indexmanagement.transform.ppl.PplResponse
import org.opensearch.indexmanagement.transform.randomTransform
import org.opensearch.indexmanagement.transform.toJsonString
import org.opensearch.rest.RestRequest
import org.opensearch.search.SearchModule
import org.opensearch.test.OpenSearchTestCase
import org.opensearch.test.rest.FakeRestChannel
import org.opensearch.test.rest.FakeRestRequest
import org.opensearch.threadpool.ThreadPool
import org.opensearch.transport.client.node.NodeClient

class RestIndexTransformActionTests : OpenSearchTestCase() {
    private val handler = RestIndexTransformAction()

    private class RecordingClient : NodeClient(Settings.EMPTY, mock<ThreadPool>()) {
        var executed = 0

        override fun <Request : ActionRequest, Response : ActionResponse> doExecute(
            action: ActionType<Response>,
            request: Request,
            listener: ActionListener<Response>,
        ) {
            executed++
        }
    }

    private fun put(json: String, client: NodeClient): FakeRestChannel {
        val request = FakeRestRequest.Builder(NamedXContentRegistry.EMPTY)
            .withMethod(RestRequest.Method.PUT)
            .withPath("/_plugins/_transform/t1")
            .withParams(mapOf("transformID" to "t1"))
            .withContent(BytesArray(json), XContentType.JSON)
            .build()
        val channel = FakeRestChannel(request, true, 1)
        handler.handleRequest(request, channel, client)
        return channel
    }

    // Without a ppl metric the body must be parsed exactly as before: a bad body fails in prepareRequest, not inside the channel consumer.
    fun `test a body without a ppl metric that does not parse fails before the request is dispatched`() {
        val client = RecordingClient()
        expectThrows(Exception::class.java) { put("""{"transform":{"description":"no required fields"}}""", client) }
        assertEquals(0, client.executed)
    }

    // A ppl metric that could splice another command into the explain query is refused before the SQL plugin is called.
    fun `test an injected ppl metric is a 400 and never reaches the SQL plugin`() {
        val client = RecordingClient()
        val body = """{"transform":{"source_index":"logs","aggregations":{"kb":{"ppl":"sum(bytes) | where bytes > 5"}}}}"""
        val channel = put(body, client)
        assertEquals(RestStatus.BAD_REQUEST, channel.capturedResponse().status())
        assertEquals(0, client.executed)
    }

    // A valid ppl metric is planned by the SQL plugin, replaced by its aggregation, and the resolved body is what is indexed.
    fun `test a ppl metric is resolved before the transform is indexed`() {
        val explain = """{"calcite":{"logical":{"rels":[{"exprs":[]}]},"physical":{"rels":[{"sourceBuilder":""" +
            """{"size":0,"aggregations":{"m":{"sum":{"field":"bytes"}}}}}]}}}"""
        var indexed: IndexTransformRequest? = null
        val client = object : NodeClient(Settings.EMPTY, mock<ThreadPool>()) {
            @Suppress("UNCHECKED_CAST")
            override fun <Request : ActionRequest, Response : ActionResponse> doExecute(
                action: ActionType<Response>,
                request: Request,
                listener: ActionListener<Response>,
            ) {
                if (action == PplAction.INSTANCE) {
                    val out = BytesStreamOutput()
                    out.writeString(explain)
                    out.writeString("application/json")
                    listener.onResponse(PplResponse(out.bytes().streamInput()) as Response)
                } else {
                    assertSame(IndexTransformAction.INSTANCE, action)
                    indexed = request as IndexTransformRequest
                }
            }
        }
        val registry = NamedXContentRegistry(SearchModule(Settings.EMPTY, emptyList()).namedXContents)
        // XCONTENT_WITHOUT_TYPE writes the transform object itself; the REST body wraps it in "transform"
        val transform = XContentType.JSON.xContent().createParser(registry, null, randomTransform().toJsonString(XCONTENT_WITHOUT_TYPE))
            .use { it.map() }.toMutableMap()
        transform["source_index"] = "logs"
        transform["aggregations"] = mapOf("kb" to mapOf("ppl" to "sum(bytes)"))
        val map = mapOf("transform" to transform)
        val request = FakeRestRequest.Builder(registry)
            .withMethod(RestRequest.Method.PUT)
            .withPath("/_plugins/_transform/t1")
            .withParams(mapOf("transformID" to "t1"))
            .withContent(BytesArray(PplMetric.toJson(map)), XContentType.JSON)
            .build()
        handler.handleRequest(request, FakeRestChannel(request, true, 1), client)
        val aggs = indexed!!.transform.aggregations.aggregatorFactories.single()
        assertEquals("kb", aggs.name)
        assertEquals("sum(bytes)", aggs.metadata["ppl"])
    }
}
