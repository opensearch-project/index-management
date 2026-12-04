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
import org.opensearch.core.xcontent.ToXContent
import org.opensearch.indexmanagement.opensearchapi.suspendUntil
import org.opensearch.indexmanagement.transform.model.Transform
import org.opensearch.search.aggregations.AggregationBuilder
import org.opensearch.search.aggregations.AggregatorFactories
import org.opensearch.transport.client.Client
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
@Suppress("TooManyFunctions")
object PplMetric {
    private const val ALIAS = "m"
    private const val MAX_CAUSE_DEPTH = 10
    private val CLOCK_FUNCTIONS = setOf(
        "NOW", "CURRENT_DATE", "CURRENT_TIME", "CURRENT_TIMESTAMP", "LOCALTIME", "LOCALTIMESTAMP", "SYSDATE",
        "UTC_TIMESTAMP", "UTC_DATE", "UTC_TIME", "CURDATE", "CURTIME",
        // not the clock, but just as nondeterministic: the stored script would not give what the user asked for
        "RAND", "RAND_INTEGER", "RANDOM", "UUID",
    )

    // Aggregations whose transform value is one number. percentile/median need an SQL plugin whose json_tree explain can serialize them;
    // on an older one the explain fails and the PUT is a 400.
    private val AGGREGATIONS = setOf("sum", "avg", "min", "max", "count", "dc", "distinct_count", "percentile", "percentile_approx", "median")

    // Aggregation types the explain may push them down to; anything else is not stored.
    private val LIFTED_TYPES = setOf("sum", "avg", "min", "max", "value_count", "cardinality", "percentiles")
    private val SOURCE_PATTERN = Regex("[a-z0-9_*][a-z0-9_.*-]*(,[a-z0-9_*][a-z0-9_.*-]*)*")
    private val CALL_HEAD = Regex("^\\s*([A-Za-z_]+)\\s*\\(")
    private val FORBIDDEN = setOf('|', ';', '`', '\n', '\r')
    private const val MAX_DEPTH = 32
    private const val ASCII_MAX = 127
    private val CLIENT_ERRORS = setOf("SyntaxCheckException", "SemanticCheckException", "ExpressionEvaluationException", "CalciteUnsupportedException")

    /**
     * The ppl text of one aggregation of a transform body: `{"ppl": "..."}` as written by the user, or `meta.ppl` as GET returns it
     * next to the stored script. When a body has both a script and `meta.ppl` (a pasted GET), the text wins and the script is re-planned.
     */
    @Suppress("UNCHECKED_CAST")
    fun pplText(agg: Map<String, Any?>): String? {
        if (agg.containsKey("ppl")) {
            if (agg.keys.any { it != "ppl" && it != "meta" }) {
                throw OpenSearchStatusException("ppl metric: give either [ppl] or an aggregation, not both", RestStatus.BAD_REQUEST)
            }
            return agg["ppl"] as? String
        }
        return (agg["meta"] as? Map<String, Any?>)?.get("ppl") as? String
    }

    @Suppress("UNCHECKED_CAST")
    fun hasPplMetric(body: Map<String, Any?>): Boolean =
        ((body["transform"] as? Map<String, Any?>)?.get("aggregations") as? Map<String, Any?>)
            ?.values?.any { (it as? Map<String, Any?>)?.let { a -> a.containsKey("ppl") || pplText(a) != null } == true } == true

    @Suppress("UNCHECKED_CAST", "ReturnCount")
    fun resolve(client: NodeClient, body: Map<String, Any?>, done: ActionListener<Map<String, Any?>>) {
        val transform = body["transform"] as? Map<String, Any?> ?: return done.onResponse(body)
        val aggs = transform["aggregations"] as? Map<String, Any?> ?: return done.onResponse(body)
        val source = transform["source_index"] as? String ?: return done.onResponse(body)
        val pending = aggs.entries.filter { (it.value as? Map<String, Any?>)?.let { a -> a.containsKey("ppl") || pplText(a) != null } == true }
        if (pending.isEmpty()) return done.onResponse(body)
        val resolved = LinkedHashMap(aggs)
        fun next(i: Int) {
            if (i == pending.size) {
                return done.onResponse(body + ("transform" to (transform + ("aggregations" to resolved))))
            }
            val name = pending[i].key
            val call = try {
                pplText(pending[i].value as Map<String, Any?>)
            } catch (e: OpenSearchStatusException) {
                return done.onFailure(e)
            } ?: return done.onFailure(IllegalArgumentException("ppl metric [$name] must be a string"))
            try {
                validate(name, source, call)
            } catch (e: OpenSearchStatusException) {
                return done.onFailure(e)
            }
            explain(
                client, name, source, call,
                object : ActionListener<String> {
                    override fun onResponse(explainJson: String) {
                        try {
                            resolved[name] = extractAggregation(name, call, explainJson)
                        } catch (e: Exception) {
                            return done.onFailure(e)
                        }
                        next(i + 1)
                    }

                    override fun onFailure(e: Exception) = done.onFailure(e)
                },
            )
        }
        next(0)
    }

    /** Plans `source=<source> | stats <call> as m` in the SQL plugin; the listener gets the json_tree explain, or a 4xx/5xx error. */
    fun explain(client: Client, name: String, source: String, call: String, listener: ActionListener<String>) {
        val onPlan = object : ActionListener<ActionResponse> {
            override fun onResponse(response: ActionResponse) {
                val json = try {
                    asPplResponse(response).result
                } catch (e: Exception) {
                    return listener.onFailure(e)
                }
                listener.onResponse(json)
            }

            override fun onFailure(e: Exception) = listener.onFailure(toClientError(name, e))
        }
        try {
            client.execute(PplAction.INSTANCE, PplRequest("source=$source | stats $call as $ALIAS"), onPlan)
        } catch (e: Exception) {
            listener.onFailure(toClientError(name, e))
        }
    }

    /**
     * The call and source are spliced into `source=<source> | stats <call> as m`, so both are checked before anything is planned:
     * the source must be a plain index pattern, and the call exactly one supported aggregation call with nothing after it.
     * `|`, `;`, backticks, line breaks and non-ASCII are refused anywhere, even in a quoted string; parentheses in quotes are skipped.
     */
    @Suppress("ThrowsCount", "CyclomaticComplexMethod", "NestedBlockDepth")
    fun validate(name: String, source: String, call: String) {
        fun bad(why: String): Nothing = throw OpenSearchStatusException("ppl metric [$name]: $why", RestStatus.BAD_REQUEST)
        if (!SOURCE_PATTERN.matches(source)) bad("source_index [$source] must be a plain index pattern for a ppl metric")
        call.firstOrNull { it in FORBIDDEN || it.code > ASCII_MAX }?.let { bad("[$it] is not allowed in a ppl metric") }
        val head = CALL_HEAD.find(call) ?: bad("[$call] must be one aggregation call, like sum(bytes / 1024)")
        val fn = head.groupValues[1].lowercase()
        if (fn !in AGGREGATIONS) bad("[$fn] is not supported; supported aggregations: ${AGGREGATIONS.joinToString()}")
        var depth = 0
        var quote: Char? = null
        var i = head.range.last // the opening parenthesis
        while (i < call.length) {
            val c = call[i]
            if (quote != null) {
                if (c == '\\') {
                    i++
                } else if (c == quote) {
                    quote = null
                }
            } else {
                when {
                    c == '\'' || c == '"' -> quote = c
                    c == '(' -> if (++depth > MAX_DEPTH) bad("[$fn(...)] is nested deeper than $MAX_DEPTH")
                    c == ')' -> if (--depth == 0 && call.substring(i + 1).isNotBlank()) bad("[$call] must be one aggregation call with nothing after it")
                }
            }
            i++
        }
        if (depth != 0 || quote != null) bad("[$call] has unbalanced parentheses or quotes")
        if (fn != "count" && call.substring(head.range.last + 1).trimEnd().removeSuffix(")").isBlank()) bad("[$fn()] needs an argument")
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

    // shortcut: a denylist, not an allowlist of safe scalars: PPL has hundreds of row functions and the PR promises all of them.
    internal fun rejectClockFunctions(name: String, call: String, logical: Any?) {
        // shortcut: a denylist of the functions that read the clock or are random; a new one added to PPL slips through until listed here
        fun walk(n: Any?) {
            when (n) {
                is Map<*, *> -> {
                    val fn = (n["op"] as? Map<*, *>)?.get("name") as? String
                    val noArgs = (n["operands"] as? List<*>)?.isEmpty() == true
                    require(fn !in CLOCK_FUNCTIONS && !(fn == "UNIX_TIMESTAMP" && noArgs)) {
                        "ppl metric [$name]: [$call] reads the clock or is random ([$fn]); the value would be frozen when the transform is created"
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
        val agg = aggs[ALIAS] as Map<String, Any?>
        require(agg.keys.size == 1 && agg.keys.first() in LIFTED_TYPES) {
            "ppl metric [$name]: [$call] pushes down to ${agg.keys}, which a transform cannot store; supported: ${LIFTED_TYPES.joinToString()}"
        }
        @Suppress("UNCHECKED_CAST")
        return agg + ("meta" to ((agg["meta"] as? Map<String, Any?> ?: emptyMap()) + ("ppl" to call)))
    }

    /**
     * Schema drift: the script of a ppl metric is planned once, at PUT. Plans the stored text again and returns why the stored
     * aggregation is no longer what the text means, or null. The planning moment is in the script params and is ignored.
     * shortcut: any plan difference counts, so a SQL plugin upgrade that changes the script encoding also reports (fix: PUT again).
     */
    fun drift(
        name: String,
        call: String,
        stored: Map<String, Any?>,
        explainJson: String,
        normalize: (Map<String, Any?>) -> Map<String, Any?> = { it },
    ): String? {
        val fresh = normalize(extractAggregation(name, call, explainJson))
        if (withoutPlanTime(stored) == withoutPlanTime(fresh)) return null
        return "ppl metric [$name]: [$call] now plans to a different aggregation than the stored one " +
            "(the source mapping changed, or the SQL plugin was upgraded); PUT the transform again to re-plan it"
    }

    /**
     * Run by the job before it works: plans every ppl metric of the transform again. Returns the failure reason, or null when all
     * still plan to the stored aggregation. Both sides go through the transform's own aggregation parser and serializer first.
     */
    suspend fun checkDrift(client: Client, registry: NamedXContentRegistry, transform: Transform): String? {
        val metrics = transform.aggregations.aggregatorFactories.mapNotNull { a -> (a.metadata?.get("ppl") as? String)?.let { a.name to it } }
        if (metrics.isEmpty()) return null
        fun toMap(b: AggregatorFactories.Builder): Map<String, Any?> =
            parse(XContentFactory.jsonBuilder().also { b.toXContent(it, ToXContent.EMPTY_PARAMS) }.toString())
        val stored = toMap(transform.aggregations)

        @Suppress("UNCHECKED_CAST")
        fun normalize(name: String, agg: Map<String, Any?>): Map<String, Any?> {
            val json = toJson(mapOf(name to agg))
            val xcp = XContentType.JSON.xContent().createParser(registry, LoggingDeprecationHandler.INSTANCE, json).also { it.nextToken() }
            return toMap(AggregatorFactories.parseAggregators(xcp))[name] as Map<String, Any?>
        }
        return metrics.firstNotNullOfOrNull { (name, call) ->
            try {
                val json = client.suspendUntil<Client, String> { explain(this, name, transform.sourceIndex, call, it) }

                @Suppress("UNCHECKED_CAST")
                drift(name, call, stored[name] as Map<String, Any?>, json) { normalize(name, it) }
            } catch (e: Exception) {
                "ppl metric [$name]: [$call] can no longer be planned: ${e.message?.removePrefix("ppl metric [$name]: ")}"
            }
        }
    }

    private fun withoutPlanTime(v: Any?): Any? = when (v) {
        is Map<*, *> -> v.filterKeys { it != "utcTimestamp" }.mapValues { withoutPlanTime(it.value) }
        is List<*> -> v.map(::withoutPlanTime)
        else -> v
    }

    /** Aggregations are immutable once created; a metric re-planned from the same ppl text is not a change (the plan time differs). */
    fun sameAggregations(old: AggregatorFactories.Builder, new: AggregatorFactories.Builder): Boolean {
        fun ppl(a: AggregationBuilder) = a.metadata?.get("ppl") as? String
        val n = new.aggregatorFactories.associateBy { it.name }
        return old.aggregatorFactories.size == n.size && new.pipelineAggregatorFactories.toList() == old.pipelineAggregatorFactories.toList() &&
            old.aggregatorFactories.all { o -> n[o.name]?.let { x -> if (ppl(o) != null && ppl(x) != null) ppl(o) == ppl(x) else o == x } == true }
    }

    private fun parse(json: String): Map<String, Any?> = XContentType.JSON.xContent()
        .createParser(NamedXContentRegistry.EMPTY, LoggingDeprecationHandler.INSTANCE, json).use { it.map() }

    fun toJson(map: Map<String, Any?>): String = XContentFactory.jsonBuilder().map(map).toString()
}
