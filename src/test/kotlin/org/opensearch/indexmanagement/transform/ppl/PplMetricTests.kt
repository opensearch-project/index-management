/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.indexmanagement.transform.ppl

import org.opensearch.ExceptionsHelper
import org.opensearch.OpenSearchSecurityException
import org.opensearch.common.io.stream.BytesStreamOutput
import org.opensearch.common.settings.Settings
import org.opensearch.common.xcontent.LoggingDeprecationHandler
import org.opensearch.common.xcontent.XContentType
import org.opensearch.core.rest.RestStatus
import org.opensearch.core.tasks.TaskId
import org.opensearch.core.xcontent.NamedXContentRegistry
import org.opensearch.indexmanagement.indexstatemanagement.util.XCONTENT_WITHOUT_TYPE
import org.opensearch.indexmanagement.transform.model.Transform
import org.opensearch.indexmanagement.transform.randomTransform
import org.opensearch.indexmanagement.transform.toJsonString
import org.opensearch.script.Script
import org.opensearch.script.ScriptType
import org.opensearch.search.SearchModule
import org.opensearch.search.aggregations.AggregationBuilders
import org.opensearch.search.aggregations.AggregatorFactories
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

    private class CalciteUnsupportedException : RuntimeException(null as String?, AssertionError())

    fun `test a query the caller got wrong is a 400, an unknown failure stays a 500`() {
        val parse = PplMetric.toClientError("kb", SyntaxCheckException("[+] is not a valid term"))
        assertEquals(RestStatus.BAD_REQUEST, ExceptionsHelper.status(parse))
        val field = PplMetric.toClientError("kb", ErrorReport(IllegalArgumentException("Field [nosuch] not found.")))
        assertEquals(RestStatus.BAD_REQUEST, ExceptionsHelper.status(field))
        assertTrue(field.message!!, field.message!!.contains("Field [nosuch] not found."))
        // PPL itself rejects the query (e.g. a text field's keyword sub-field) with no message at all
        val unsupported = PplMetric.toClientError("kb", CalciteUnsupportedException())
        assertEquals(RestStatus.BAD_REQUEST, ExceptionsHelper.status(unsupported))
        assertTrue(unsupported.message!!, unsupported.message!!.contains("CalciteUnsupportedException"))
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

    fun `test count of a field is not claimed to be _doc_count`() {
        val noAgg = explain("""{"size":0,"track_total_hits":2147483647}""")
        val e = expectThrows(IllegalArgumentException::class.java) { PplMetric.extractAggregation("n", "count(latency)", noAgg) }
        assertFalse(e.message!!, e.message!!.contains("already written"))
    }

    fun `test functions of the row are accepted`() {
        val exprs = listOf(op("UNIX_TIMESTAMP", """[{"input":0}]"""), op("HOUR", """[{"input":1}]"""))
        assertEquals(setOf("sum", "meta"), PplMetric.extractAggregation("t", "max(hour(ts))", explain(sumDsl, exprs)).keys)
    }

    fun `test extracts the single pushed down aggregation from the json_tree explain`() {
        val agg = PplMetric.extractAggregation("kb", "sum(bytes / 1024)", explain(sumDsl))
        assertEquals(setOf("sum", "meta"), agg.keys)
        @Suppress("UNCHECKED_CAST")
        val script = (agg["sum"] as Map<String, Any?>)["script"] as Map<String, Any?>
        assertEquals("opensearch_compounded_script", script["lang"])
        assertEquals("""{"a":"}"}""", script["source"])
    }

    // A transform created with a ppl metric stores only the resolved aggregation (script and all). It must parse, serialize and
    // parse again unchanged, since that is the path the job takes every time it is loaded from the config index.
    fun `test the stored aggregation survives the parse and serialize round trip`() {
        val agg = PplMetric.extractAggregation("kb", "sum(bytes / 1024)", explain(sumDsl))

        @Suppress("UNCHECKED_CAST")
        val body = parseMap(randomTransform().toJsonString(XCONTENT_WITHOUT_TYPE)).toMutableMap()
        body["aggregations"] = mapOf("kb" to agg)
        val registry = NamedXContentRegistry(SearchModule(Settings.EMPTY, emptyList()).namedXContents)
        fun parser(json: String) = XContentType.JSON.xContent().createParser(registry, LoggingDeprecationHandler.INSTANCE, json).also { it.nextToken() }

        val first = Transform.parse(parser(PplMetric.toJson(body)), "t", 1, 1)
        val stored = first.toJsonString(XCONTENT_WITHOUT_TYPE)
        assertTrue(stored, stored.contains("\"meta\":{\"ppl\":\"sum(bytes / 1024)\"}"))
        assertTrue(stored, stored.contains("opensearch_compounded_script"))
        val second = Transform.parse(parser(stored), "t", 1, 1)
        assertEquals(first.aggregations, second.aggregations)
        assertEquals(first, second)
    }

    fun `test the lifted aggregation keeps the ppl text in meta so GET shows it`() {
        val agg = PplMetric.extractAggregation("kb", "sum(bytes / 1024)", explain(sumDsl))
        assertEquals(mapOf("ppl" to "sum(bytes / 1024)"), agg["meta"])
    }

    fun `test a body that came back from GET is a ppl metric again, and the ppl text wins over the stored script`() {
        val fromGet = mapOf("transform" to mapOf("aggregations" to mapOf("kb" to mapOf("sum" to mapOf("field" to "x"), "meta" to mapOf("ppl" to "sum(a)")))))
        assertTrue(PplMetric.hasPplMetric(fromGet))
        assertEquals("sum(a)", PplMetric.pplText(mapOf("sum" to mapOf("field" to "x"), "meta" to mapOf("ppl" to "sum(a)"))))
        assertEquals("sum(b)", PplMetric.pplText(mapOf("ppl" to "sum(b)")))
        assertNull(PplMetric.pplText(mapOf("sum" to mapOf("field" to "x"))))
        val both = expectThrows(Exception::class.java) { PplMetric.pplText(mapOf("ppl" to "sum(b)", "sum" to mapOf("field" to "x"))) }
        assertEquals(RestStatus.BAD_REQUEST, ExceptionsHelper.status(both))
    }

    // The explain puts the clock of the planning moment into the script params, so two plans of the same call are never equal as text.
    fun `test drift is a plan that differs from the stored one, not a different planning time`() {
        val stored = PplMetric.extractAggregation("kb", "sum(bytes / 1024)", explain(sumDsl))
        val later = explain(sumDsl.replace("\"SOURCES\":[0]", "\"SOURCES\":[0],\"utcTimestamp\":42"))
        assertNull(PplMetric.drift("kb", "sum(bytes / 1024)", stored, later))
        val retyped = explain(sumDsl.replace("\"SOURCES\":[0]", "\"SOURCES\":[1]"))
        val msg = PplMetric.drift("kb", "sum(bytes / 1024)", stored, retyped)!!
        assertTrue(msg, msg.contains("ppl metric [kb]") && msg.contains("sum(bytes / 1024)") && msg.contains("PUT the transform again"))
    }

    private fun pplSum(ppl: String, stamp: Long): AggregatorFactories.Builder = AggregatorFactories.builder().addAggregator(
        AggregationBuilders.sum("kb").script(Script(ScriptType.INLINE, "opensearch_compounded_script", "s", mapOf("utcTimestamp" to stamp)))
            .setMetadata(mapOf("ppl" to ppl)),
    )

    // An in-place PUT of what GET returned re-plans the metric; aggregations are immutable, so that must not look like an edit.
    fun `test re-planning the same ppl text is not a modification of the aggregations, a different text is`() {
        assertTrue(PplMetric.sameAggregations(pplSum("sum(a)", 1), pplSum("sum(a)", 2)))
        assertFalse(PplMetric.sameAggregations(pplSum("sum(a)", 1), pplSum("sum(b)", 1)))
        val plain = AggregatorFactories.builder().addAggregator(AggregationBuilders.sum("kb").field("a"))
        assertTrue(PplMetric.sameAggregations(plain, plain))
        assertFalse(PplMetric.sameAggregations(plain, pplSum("sum(a)", 1)))
    }

    private fun rejected(call: String, source: String = "logs"): String {
        val e = expectThrows(Exception::class.java) { PplMetric.validate("kb", source, call) }
        assertEquals(e.message, RestStatus.BAD_REQUEST, ExceptionsHelper.status(e))
        return e.message!!
    }

    // The metric is spliced into `source=<index> | stats <call> as m`: anything that could add a command or a second clause is a 400.
    fun `test a call that is not exactly one aggregation call is rejected`() {
        for (call in listOf(
            "sum(bytes) | where bytes > 5", "sum(bytes)\n| stats count()", "sum(bytes)\r", "sum(bytes); delete", "sum(`bytes`)",
            "sum(bytes) as q", "max(if(host = 'a|b', 1, 0))", "sum(a) / count()", "round(avg(x), 2)", "bytes", "sum(bytes", "sum(bytes))", "(sum(bytes))", "",
        )) {
            rejected(call)
        }
    }

    // SECURITY.md F1: these reached the SQL plugin and came back as 500s.
    fun `test malformed calls that used to be 500s are 400s`() {
        rejected("sum()")
        rejected("sum(\u00e9\u4e2d\u6587)")
        rejected("sum(bytes) | stats count()")
        rejected("sum(" + "(".repeat(5000) + "bytes" + ")".repeat(5000) + ")")
    }

    fun `test aggregations whose result is not one number are rejected up front`() {
        for (call in listOf("stddev_pop(x)", "take(x, 1)", "values(x)", "earliest(x)")) {
            assertTrue(call, rejected(call).contains("supported aggregations"))
        }
    }

    fun `test a source that is not a plain index pattern is rejected`() {
        for (source in listOf("logs | where a > 1", "logs\nsecret", "logs;x", "`logs`", "logs secret", "logs,", "")) {
            rejected("sum(bytes)", source)
        }
    }

    fun `test ordinary calls and sources pass validation`() {
        for (call in listOf(
            "sum(bytes / 1024)", "avg(abs(x))", "max(length(uri))", "dc(lower(host))", "SUM(x)", "count()", "count(latency)",
            "sum(if(status >= 500, 1, 0))", "count(eval(status >= 500))", "max(if(host = 'a)b', 1, 0))", "distinct_count(x)", "percentile(x, 95)", "percentile(x, 50)", "median(x)", "percentile_approx(x, 99)",
        )) {
            PplMetric.validate("kb", "logs", call)
        }
        for (source in listOf("logs", "logs-2026.12.*", "logs*,metrics", "my_index")) PplMetric.validate("kb", source, "sum(x)")
    }

    // M4: if the SQL plugin ever pushes an allowed call down to another aggregation type, it is not stored.
    fun `test a lifted aggregation of an unsupported type is rejected`() {
        val stats = """{"size":0,"aggregations":{"m":{"stats":{"field":"x"}}}}"""
        val e = expectThrows(IllegalArgumentException::class.java) { PplMetric.extractAggregation("kb", "max(x)", explain(stats)) }
        assertTrue(e.message!!, e.message!!.contains("stats"))
    }

    // percentile(x, 95) / median(x) push down as a percentiles aggregation with the keyed and tdigest defaults spelled out.
    private val pctDsl = """{"size":0,"aggregations":{"m":{"percentiles":{"field":"x","percents":[95.0],"keyed":true,"tdigest":{"compression":100.0}}}}}"""

    fun `test percentile is lifted as a percentiles aggregation that keeps its ppl text`() {
        val agg = PplMetric.extractAggregation("p", "percentile(x, 95)", explain(pctDsl))
        assertEquals(setOf("percentiles", "meta"), agg.keys)
        assertEquals(mapOf("ppl" to "percentile(x, 95)"), agg["meta"])
    }

    // A transform with a percentiles ppl metric must parse, serialize and parse again unchanged (keyed, tdigest and all).
    fun `test a stored percentiles aggregation survives the round trip`() {
        val agg = PplMetric.extractAggregation("p", "percentile(x, 95)", explain(pctDsl))
        val body = parseMap(randomTransform().toJsonString(XCONTENT_WITHOUT_TYPE)).toMutableMap()
        body["aggregations"] = mapOf("p" to agg)
        val registry = NamedXContentRegistry(SearchModule(Settings.EMPTY, emptyList()).namedXContents)
        fun parser(json: String) = XContentType.JSON.xContent().createParser(registry, LoggingDeprecationHandler.INSTANCE, json).also { it.nextToken() }
        val first = Transform.parse(parser(PplMetric.toJson(body)), "t", 1, 1)
        val second = Transform.parse(parser(first.toJsonString(XCONTENT_WITHOUT_TYPE)), "t", 1, 1)
        assertEquals(first, second)
    }

    fun `test nondeterministic functions are rejected`() {
        for (f in listOf("RAND", "RAND_INTEGER", "UUID")) {
            val e = expectThrows(IllegalArgumentException::class.java) {
                PplMetric.extractAggregation("t", "max(x)", explain(sumDsl, listOf(op("PLUS", "[${op(f)}]"))))
            }
            assertTrue(e.message!!, e.message!!.contains("[$f]") && e.message!!.contains("frozen"))
        }
    }

    private fun parseMap(json: String): Map<String, Any?> = XContentType.JSON.xContent()
        .createParser(NamedXContentRegistry.EMPTY, LoggingDeprecationHandler.INSTANCE, json).use { it.map() }

    // The SQL plugin reads these fields by position (TransportPPLQueryRequest); the order and types are the contract.
    fun `test the request is written in the wire order of the SQL plugin request`() {
        val out = BytesStreamOutput()
        PplRequest("source=t | stats sum(x) as m").writeTo(out)
        val sin = out.bytes().streamInput()
        TaskId.readFromStream(sin) // ActionRequest: parent task id
        assertEquals("source=t | stats sum(x) as m", sin.readOptionalString())
        assertEquals("json_tree", sin.readOptionalString())
        assertEquals("standard", sin.readOptionalString())
        assertNull(sin.readOptionalString())
        assertEquals("/_plugins/_ppl/_explain", sin.readOptionalString())
        assertTrue(sin.readBoolean()) // sanitize
        assertEquals(PplRequest.Style.COMPACT, sin.readEnum(PplRequest.Style::class.java))
        assertFalse(sin.readBoolean()) // profile
        assertFalse(sin.readBoolean()) // analyze
        assertNull(sin.readOptionalString())
        assertNull(sin.readOptionalLong())
        assertNull(sin.readOptionalLong())
        assertEquals(0, sin.available())
    }
}
