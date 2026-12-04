/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.indexmanagement.transform.resthandler

import com.nhaarman.mockitokotlin2.mock
import org.opensearch.action.ActionRequest
import org.opensearch.action.ActionType
import org.opensearch.common.settings.Settings
import org.opensearch.common.xcontent.XContentType
import org.opensearch.core.action.ActionListener
import org.opensearch.core.action.ActionResponse
import org.opensearch.core.common.bytes.BytesArray
import org.opensearch.core.rest.RestStatus
import org.opensearch.core.xcontent.NamedXContentRegistry
import org.opensearch.rest.RestRequest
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
}
