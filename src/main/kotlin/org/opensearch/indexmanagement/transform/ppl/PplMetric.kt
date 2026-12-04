/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.indexmanagement.transform.ppl

import org.opensearch.OpenSearchException
import org.opensearch.OpenSearchStatusException
import org.opensearch.action.ActionRequest
import org.opensearch.action.ActionRequestValidationException
import org.opensearch.action.ActionType
import org.opensearch.common.io.stream.BytesStreamOutput
import org.opensearch.common.xcontent.LoggingDeprecationHandler
import org.opensearch.common.xcontent.XContentFactory
import org.opensearch.common.xcontent.XContentType
import org.opensearch.core.action.ActionListener
import org.opensearch.core.action.ActionResponse
import org.opensearch.core.common.io.stream.StreamInput
import org.opensearch.core.common.io.stream.StreamOutput
import org.opensearch.core.rest.RestStatus
import org.opensearch.core.xcontent.NamedXContentRegistry
import org.opensearch.transport.client.node.NodeClient

// The SQL plugin's transport action, re-declared by wire format so ISM needs no compile-time dependency on the SQL plugin.
// shortcut: this mirrors TransportPPLQueryRequest field by field (sql@70c9b00db); any change there breaks it.
const val PPL_ACTION_NAME = "cluster:admin/opensearch/ppl"

class PplAction private constructor() : ActionType<ActionResponse>(PPL_ACTION_NAME, ::PplResponse) {
    companion object {
        val INSTANCE = PplAction()
    }
}

class PplRequest(private val query: String) : ActionRequest() {
    override fun validate(): ActionRequestValidationException? = null

    override fun writeTo(out: StreamOutput) {
        super.writeTo(out)
        out.writeOptionalString(query) // pplQuery
        out.writeOptionalString("json_tree") // format: explain as a JSON tree, sourceBuilder as an object
        out.writeOptionalString("standard") // explainMode
        out.writeOptionalString(null) // jsonContent
        out.writeOptionalString("/_plugins/_ppl/_explain") // path: ends with /_explain => explain
        out.writeBoolean(true) // sanitize
        out.writeEnum(Style.COMPACT)
        out.writeBoolean(false) // profile
        out.writeBoolean(false) // analyze
        out.writeOptionalString(null) // queryId
        out.writeOptionalLong(null) // waitForCompletionTimeout
        out.writeOptionalLong(null) // keepAlive
    }

    // Same ordinals as JsonResponseFormatter.Style (PRETTY, COMPACT); writeEnum writes the ordinal.
    enum class Style { PRETTY, COMPACT }
}

class PplResponse(sin: StreamInput) : ActionResponse() {
    val result: String = sin.readString().also {
        sin.readString() /* contentType */
    }
    override fun writeTo(out: StreamOutput) = throw UnsupportedOperationException()
}

/**
 * Resolves `"<name>": {"ppl": "<aggregate call>"}` entries of a transform body into plain aggregation DSL:
 * asks the SQL plugin to EXPLAIN `source=<index> | stats <call> as m` and lifts the pushed-down `aggregations.m`.
 * What is stored in the transform is that DSL (a sum/avg/min/max whose script is a serialized Calcite expression).
 */
object PplMetric {
    private const val ALIAS = "m"
    private const val MAX_CAUSE_DEPTH = 10
    private val CLOCK_FUNCTIONS = setOf(
        "NOW", "CURRENT_DATE", "CURRENT_TIME", "CURRENT_TIMESTAMP", "LOCALTIME", "LOCALTIMESTAMP", "SYSDATE",
        "UTC_TIMESTAMP", "UTC_DATE", "UTC_TIME", "CURDATE", "CURTIME",
    )
    private val CLIENT_ERRORS = setOf("SyntaxCheckException", "SemanticCheckException", "ExpressionEvaluationException", "CalciteUnsupportedException")

    @Suppress("UNCHECKED_CAST")
    fun hasPplMetric(body: Map<String, Any?>): Boolean =
        ((body["transform"] as? Map<String, Any?>)?.get("aggregations") as? Map<String, Any?>)
            ?.values?.any { (it as? Map<String, Any?>)?.containsKey("ppl") == true } == true

    @Suppress("UNCHECKED_CAST", "ReturnCount")
    fun resolve(client: NodeClient, body: Map<String, Any?>, done: ActionListener<Map<String, Any?>>) {
        val transform = body["transform"] as? Map<String, Any?> ?: return done.onResponse(body)
        val aggs = transform["aggregations"] as? Map<String, Any?> ?: return done.onResponse(body)
        val source = transform["source_index"] as? String ?: return done.onResponse(body)
        val pending = aggs.entries.filter { (it.value as? Map<String, Any?>)?.containsKey("ppl") == true }
        if (pending.isEmpty()) return done.onResponse(body)
        val resolved = LinkedHashMap(aggs)
        fun next(i: Int) {
            if (i == pending.size) {
                return done.onResponse(body + ("transform" to (transform + ("aggregations" to resolved))))
            }
            val name = pending[i].key
            val call = (pending[i].value as Map<String, Any?>)["ppl"] as? String
                ?: return done.onFailure(IllegalArgumentException("ppl metric [$name] must be a string"))
            val listener = object : ActionListener<ActionResponse> {
                override fun onResponse(response: ActionResponse) {
                    try {
                        resolved[name] = extractAggregation(name, call, asPplResponse(response).result)
                        next(i + 1)
                    } catch (e: Exception) {
                        done.onFailure(e)
                    }
                }

                override fun onFailure(e: Exception) = done.onFailure(toClientError(name, e))
            }
            try {
                client.execute(PplAction.INSTANCE, PplRequest("source=$source | stats $call as $ALIAS"), listener)
            } catch (e: Exception) {
                done.onFailure(toClientError(name, e))
            }
        }
        next(0)
    }

    // Errors of the explain call that are the caller's to fix get a 4xx instead of the 500 the transport layer would give.
    @Suppress("ReturnCount")
    fun toClientError(name: String, e: Exception): Exception {
        // NodeClient has no transport action under the name: the SQL plugin is not installed on this node
        if (e is IllegalStateException && e.message?.startsWith("failed to find action") == true) {
            return OpenSearchStatusException("ppl metric [$name]: SQL plugin required (opensearch-sql is not installed)", RestStatus.BAD_REQUEST)
        }
        val chain = generateSequence<Throwable>(e) { it.cause }.take(MAX_CAUSE_DEPTH).toList()
        // security plugin denial (e.g. no read on the source): keep its status
        val denied = chain.firstOrNull { it is OpenSearchException && it.status().let { s -> s == RestStatus.FORBIDDEN || s == RestStatus.UNAUTHORIZED } }
        if (denied is OpenSearchException) return OpenSearchStatusException(denied.message, denied.status(), e)
        // SQL plugin exception types are matched by simple name: ISM has no compile dependency on the SQL plugin
        val bad = chain.firstOrNull { it is IllegalArgumentException || it.javaClass.simpleName in CLIENT_ERRORS }
        if (bad != null) return OpenSearchStatusException("ppl metric [$name]: ${bad.message ?: bad.javaClass.simpleName}", RestStatus.BAD_REQUEST, e)
        return e
    }

    // On the node that runs the action the SQL plugin's response object comes back as is, from another classloader:
    // round-trip it through the stream, as the SQL plugin does for foreign requests.
    private fun asPplResponse(r: ActionResponse): PplResponse = if (r is PplResponse) {
        r
    } else {
        BytesStreamOutput().use { out ->
            r.writeTo(out)
            PplResponse(out.bytes().streamInput())
        }
    }

    internal fun rejectClockFunctions(name: String, call: String, logical: Any?) {
        // shortcut: a denylist of the functions that read the clock; a new one added to PPL slips through until listed here
        fun walk(n: Any?) {
            when (n) {
                is Map<*, *> -> {
                    val fn = (n["op"] as? Map<*, *>)?.get("name") as? String
                    val noArgs = (n["operands"] as? List<*>)?.isEmpty() == true
                    require(fn !in CLOCK_FUNCTIONS && !(fn == "UNIX_TIMESTAMP" && noArgs)) {
                        "ppl metric [$name]: [$call] reads the clock ([$fn]); the value would be frozen when the transform is created"
                    }
                    n.values.forEach(::walk)
                }

                is List<*> -> n.forEach(::walk)
            }
        }
        walk(logical)
    }

    // `physical.rels[*].sourceBuilder` of the json_tree explain is the pushed-down search request as an object.
    @Suppress("UNCHECKED_CAST")
    fun extractAggregation(name: String, call: String, explainJson: String): Map<String, Any?> {
        val calcite = parse(explainJson)["calcite"] as? Map<String, Any?>
        rejectClockFunctions(name, call, calcite?.get("logical"))
        val physical = calcite?.get("physical") as? Map<String, Any?>
            ?: throw IllegalArgumentException("ppl metric [$name]: no calcite plan returned for [$call]")
        val rels = physical["rels"] as? List<Map<String, Any?>> ?: emptyList()
        val dsl = rels.firstNotNullOfOrNull { it["sourceBuilder"] as? Map<String, Any?> }
            ?: throw IllegalArgumentException("ppl metric [$name]: [$call] was not pushed down as a search")
        val aggs = dsl["aggregations"] as? Map<String, Any?>
        require(aggs != null || call.replace(" ", "") != "count()") {
            "ppl metric [$name]: [$call] is already written to every bucket as _doc_count; remove this metric"
        }
        // count() pushes down to track_total_hits, not an aggregation: it is the bucket's _doc_count in a transform.
        require(aggs != null && aggs.size == 1 && aggs.containsKey(ALIAS)) {
            "ppl metric [$name]: [$call] must be one aggregate that pushes down to a single aggregation (count() is _doc_count)"
        }
        return aggs[ALIAS] as Map<String, Any?>
    }

    private fun parse(json: String): Map<String, Any?> = XContentType.JSON.xContent()
        .createParser(NamedXContentRegistry.EMPTY, LoggingDeprecationHandler.INSTANCE, json).use { it.map() }

    fun toJson(map: Map<String, Any?>): String = XContentFactory.jsonBuilder().map(map).toString()
}
