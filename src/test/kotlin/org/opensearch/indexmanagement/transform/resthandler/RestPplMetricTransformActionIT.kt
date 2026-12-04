/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.indexmanagement.transform.resthandler

import org.apache.hc.core5.http.ContentType
import org.apache.hc.core5.http.io.entity.StringEntity
import org.opensearch.client.ResponseException
import org.opensearch.common.settings.Settings
import org.opensearch.core.rest.RestStatus
import org.opensearch.indexmanagement.IndexManagementPlugin.Companion.TRANSFORM_BASE_URI
import org.opensearch.indexmanagement.makeRequest
import org.opensearch.indexmanagement.transform.TransformRestTestCase

/**
 * REST tests of the `ppl` aggregation metric that need no SQL plugin: the integTest cluster of this repo has none
 * (it loads job-scheduler, notifications, security and ccr only), so planning a ppl metric, the stored aggregation,
 * and drift cannot be exercised here; those are covered by PplMetricTests and by hand on a node that has the SQL plugin.
 */
class RestPplMetricTransformActionIT : TransformRestTestCase() {
    // the cluster is shared by the tests of a class and indices are not wiped between them
    private val source get() = "ppl-it-source-${getTestName().lowercase().filter { it.isLetterOrDigit() }}"

    private fun body(aggregations: String) = """
        {"transform":{"enabled":false,"continuous":false,
        "schedule":{"interval":{"period":1,"unit":"Minutes","start_time":1602100553}},
        "description":"ppl it","source_index":"$source","target_index":"ppl-it-target","page_size":10,
        "groups":[{"terms":{"source_field":"host","target_field":"host"}}],
        "aggregations":$aggregations}}
    """.trimIndent()

    private fun put(id: String, json: String) =
        client().makeRequest("PUT", "$TRANSFORM_BASE_URI/$id", emptyMap(), StringEntity(json, ContentType.APPLICATION_JSON))

    private fun createSource() = createIndex(source, Settings.EMPTY, """"properties":{"host":{"type":"keyword"},"bytes":{"type":"long"}}""")

    private fun assertBadRequest(id: String, json: String, reason: String) {
        val e = expectThrows(ResponseException::class.java) { put(id, json) }
        assertEquals(RestStatus.BAD_REQUEST, e.response.restStatus())
        val message = e.response.asMap().toString()
        assertTrue("expected [$reason] in $message", message.contains(reason))
        // nothing was stored
        val get = expectThrows(ResponseException::class.java) { client().makeRequest("GET", "$TRANSFORM_BASE_URI/$id") }
        assertEquals(RestStatus.NOT_FOUND, get.response.restStatus())
    }

    fun `test a ppl metric without the SQL plugin is a 400 that says so`() {
        createSource()
        assertBadRequest("ppl-no-sql", body("""{"kb":{"ppl":"sum(bytes / 1024)"}}"""), "SQL plugin required")
    }

    // GET returns meta.ppl next to the stored aggregation, and a PUT of that body is a ppl metric again (planned again), so it needs SQL too.
    fun `test a body with meta ppl is planned again, so it is a 400 without the SQL plugin`() {
        createSource()
        val agg = """{"kb":{"sum":{"field":"bytes"},"meta":{"ppl":"sum(bytes)"}}}"""
        assertBadRequest("ppl-meta-no-sql", body(agg), "SQL plugin required")
    }

    fun `test a ppl metric that would splice another command is a 400 before the SQL plugin is asked`() {
        createSource()
        assertBadRequest("ppl-pipe", body("""{"kb":{"ppl":"sum(bytes) | where bytes > 5"}}"""), "is not allowed in a ppl metric")
    }

    fun `test an unsupported aggregation call is a 400 naming the supported ones`() {
        createSource()
        assertBadRequest("ppl-pct", body("""{"kb":{"ppl":"percentile(bytes, 95)"}}"""), "supported aggregations")
    }

    fun `test a ppl metric next to a plain aggregation in one entry is a 400`() {
        createSource()
        assertBadRequest("ppl-both", body("""{"kb":{"ppl":"sum(bytes)","sum":{"field":"bytes"}}}"""), "either [ppl] or an aggregation")
    }

    // Sanity only: not RED-able. The M1 behavior (original bytes parsed, errors raised before dispatch) is not visible over REST
    // (the status and message are the same either way) and is covered by RestIndexTransformActionTests.
    fun `test a transform without a ppl metric is created as before`() {
        createSource()
        val response = put("ppl-plain", body("""{"kb":{"sum":{"field":"bytes"}}}"""))
        assertEquals(RestStatus.CREATED, response.restStatus())
    }
}
