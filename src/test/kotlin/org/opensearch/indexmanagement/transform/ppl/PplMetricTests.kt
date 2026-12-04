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
    private fun op(name: String, operands: String = "[]") = """{"op":{"name":"$name","kind":"OTHER_FUNCTION"},"operands":$operands}"""

    private fun explain(sourceBuilder: String, logicalExprs: List<String> = listOf(op("MAX"))): String =
        """{"calcite":{"logical":{"rels":[{"id":"0","relOp":"LogicalProject","exprs":[${logicalExprs.joinToString(",")}]}]},""" +
            """"physical":{"rels":[{"id":"0","relOp":"CalciteEnumerableIndexScan","sourceBuilder":$sourceBuilder}]}}}"""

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

    // The script params freeze `utcTimestamp` at PUT time, so now() would silently stop moving. Rejected up front.
    fun `test functions that read the clock are rejected`() {
        for (f in listOf("NOW", "CURRENT_DATE", "CURRENT_TIME", "SYSDATE", "UTC_TIMESTAMP", "UTC_DATE")) {
            val e = expectThrows(IllegalArgumentException::class.java) {
                PplMetric.extractAggregation("t", "max(x)", explain(sumDsl, listOf(op("UNIX_TIMESTAMP", "[${op(f)}]"))))
            }
            assertTrue(e.message!!, e.message!!.contains("[$f]") && e.message!!.contains("frozen"))
        }
        // unix_timestamp() with no argument is now()
        expectThrows(IllegalArgumentException::class.java) {
            PplMetric.extractAggregation("t", "max(unix_timestamp())", explain(sumDsl, listOf(op("UNIX_TIMESTAMP"))))
        }
    }

    fun `test count is rejected with a message that points at _doc_count`() {
        val noAgg = explain("""{"size":0,"track_total_hits":2147483647}""")
        val e = expectThrows(IllegalArgumentException::class.java) { PplMetric.extractAggregation("n", "count()", noAgg) }
        assertTrue(e.message!!, e.message!!.contains("[count()] is already written to every bucket as _doc_count"))
    }

    fun `test functions of the row are accepted`() {
        val exprs = listOf(op("UNIX_TIMESTAMP", """[{"input":0}]"""), op("HOUR", """[{"input":1}]"""))
        assertEquals(setOf("sum"), PplMetric.extractAggregation("t", "max(hour(ts))", explain(sumDsl, exprs)).keys)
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
