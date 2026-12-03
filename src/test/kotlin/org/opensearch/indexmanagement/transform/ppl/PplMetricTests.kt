/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.indexmanagement.transform.ppl

import org.opensearch.ExceptionsHelper
import org.opensearch.OpenSearchSecurityException
import org.opensearch.core.rest.RestStatus
import org.opensearch.test.OpenSearchTestCase

class PplMetricTests : OpenSearchTestCase() {
    // Shape of `_plugins/_ppl/_explain?format=json_tree` (sql plugin): physical.rels[*].sourceBuilder is an object, not a string.
    // The script source carries braces and quotes on purpose: a string scrape would trip on them, a JSON tree does not care.
    private fun explain(sourceBuilder: String, logicalOps: List<String> = listOf("MAX")): String {
        val ops = logicalOps.joinToString(",") { """{"op":{"name":"$it","kind":"OTHER_FUNCTION"},"operands":[]}""" }
        return """{"calcite":{"logical":{"rels":[{"id":"0","relOp":"LogicalProject","exprs":[$ops]}]},""" +
            """"physical":{"rels":[{"id":"0","relOp":"CalciteEnumerableIndexScan","sourceBuilder":$sourceBuilder}]}}}"""
    }

    private val sumDsl = """{"size":0,"aggregations":{"m":{"sum":{"script":{"source":"{\"a\":\"}\"}","lang":"opensearch_compounded_script","params":{"SOURCES":[0]}}}}}}"""

    fun `test a missing SQL plugin is a 400 that says so`() {
        // NodeClient throws this when no transport action is registered under the name
        val e = PplMetric.toClientError("kb", IllegalStateException("failed to find action [cluster:admin/opensearch/ppl] to execute"))
        assertEquals(RestStatus.BAD_REQUEST, ExceptionsHelper.status(e))
        assertTrue(e.message!!, e.message!!.contains("SQL plugin required"))
    }

    // The SQL plugin wraps what the security plugin throws in its own RuntimeException (ErrorReport), which is a 500.
    private class ErrorReport(cause: Throwable) : RuntimeException(cause.message, cause)

    fun `test a source the caller cannot read is a 403`() {
        val denied = OpenSearchSecurityException("no permissions for [indices:admin/mappings/get] and User [name=u]", RestStatus.FORBIDDEN)
        val e = PplMetric.toClientError("kb", ErrorReport(denied))
        assertEquals(RestStatus.FORBIDDEN, ExceptionsHelper.status(e))
        assertTrue(e.message!!, e.message!!.contains("indices:admin/mappings/get"))
    }

    // the SQL plugin's own exception types, matched by simple name because ISM has no compile dependency on it
    private class SyntaxCheckException(msg: String) : RuntimeException(msg)

    fun `test a query the caller got wrong is a 400, an unknown failure stays a 500`() {
        val parse = PplMetric.toClientError("kb", SyntaxCheckException("[+] is not a valid term"))
        assertEquals(RestStatus.BAD_REQUEST, ExceptionsHelper.status(parse))
        val field = PplMetric.toClientError("kb", ErrorReport(IllegalArgumentException("Field [nosuch] not found.")))
        assertEquals(RestStatus.BAD_REQUEST, ExceptionsHelper.status(field))
        assertTrue(field.message!!, field.message!!.contains("Field [nosuch] not found."))
        val bug = PplMetric.toClientError("kb", NullPointerException("boom"))
        assertEquals(RestStatus.INTERNAL_SERVER_ERROR, ExceptionsHelper.status(bug))
    }

    fun `test extracts the single pushed down aggregation from the json_tree explain`() {
        val agg = PplMetric.extractAggregation("kb", "sum(bytes / 1024)", explain(sumDsl))
        assertEquals(setOf("sum"), agg.keys)
        @Suppress("UNCHECKED_CAST")
        val script = (agg["sum"] as Map<String, Any?>)["script"] as Map<String, Any?>
        assertEquals("opensearch_compounded_script", script["lang"])
        assertEquals("""{"a":"}"}""", script["source"])
    }
}
