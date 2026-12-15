/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.indexmanagement.transform

import org.opensearch.indexmanagement.transform.model.Transform
import org.opensearch.search.DocValueFormat
import org.opensearch.search.aggregations.metrics.InternalAvg
import org.opensearch.search.aggregations.metrics.InternalMax
import org.opensearch.search.aggregations.metrics.InternalMin
import org.opensearch.search.aggregations.metrics.InternalSum
import org.opensearch.search.aggregations.metrics.InternalTDigestPercentiles
import org.opensearch.search.aggregations.metrics.TDigestState
import org.opensearch.search.aggregations.metrics.internalCardinalityOf
import org.opensearch.test.OpenSearchTestCase

class TransformAggregationValueTests : OpenSearchTestCase() {
    private fun value(agg: org.opensearch.search.aggregations.Aggregation, dateFields: Map<String, Any> = emptyMap()) =
        TransformSearchService.getAggregationValue(agg, dateFields)

    private val ppl = mapOf<String, Any>("ppl" to "x")

    // A group with no value for the field: avg is 0/0, max is -Infinity, min is +Infinity. A ppl metric writes null, as PPL does.
    fun `test an all-null group of a ppl metric has null avg min and max`() {
        assertNull(value(InternalAvg("a", 0.0, 0L, DocValueFormat.RAW, ppl)))
        assertNull(value(InternalMax("m", Double.NEGATIVE_INFINITY, DocValueFormat.RAW, ppl)))
        assertNull(value(InternalMin("m", Double.POSITIVE_INFINITY, DocValueFormat.RAW, ppl)))
    }

    fun `test an all-null group on a date target field is null for a ppl metric, not epoch 0`() {
        assertNull(value(InternalMax("d", Double.NEGATIVE_INFINITY, DocValueFormat.RAW, ppl), mapOf("d" to "x")))
    }

    // Plain transforms keep what they always wrote.
    fun `test an all-null group of a plain transform is unchanged`() {
        assertTrue((value(InternalAvg("a", 0.0, 0L, DocValueFormat.RAW, emptyMap())) as Double).isNaN())
        assertEquals(Double.NEGATIVE_INFINITY, value(InternalMax("m", Double.NEGATIVE_INFINITY, DocValueFormat.RAW, emptyMap())))
        assertEquals(Double.POSITIVE_INFINITY, value(InternalMin("m", Double.POSITIVE_INFINITY, DocValueFormat.RAW, emptyMap())))
        assertEquals(Long.MIN_VALUE, value(InternalMax("d", Double.NEGATIVE_INFINITY, DocValueFormat.RAW, emptyMap()), mapOf("d" to "x")))
    }

    fun `test normal values are unchanged`() {
        assertEquals(2.5, value(InternalAvg("a", 5.0, 2L, DocValueFormat.RAW, emptyMap())))
        assertEquals(7.0, value(InternalMax("m", 7.0, DocValueFormat.RAW, emptyMap())))
        assertEquals(0.0, value(InternalSum("s", 0.0, DocValueFormat.RAW, emptyMap())))
        assertEquals(1000L, value(InternalMax("d", 1000.0, DocValueFormat.RAW, emptyMap()), mapOf("d" to "x")))
    }

    // ppl `dc(f)` pushes down as a cardinality aggregation
    fun `test cardinality is an allowed transform aggregation with a numeric value`() {
        assertTrue(Transform.supportedAggregations.contains("cardinality"))
        assertEquals(3.0, value(internalCardinalityOf("dc", 11L, 222222L, 33333333L)))
    }

    private fun percentiles(vararg percents: Double, meta: Map<String, Any>?): InternalTDigestPercentiles {
        val state = TDigestState(100.0)
        (1..100).forEach { state.add(it.toDouble()) }
        return InternalTDigestPercentiles("p", percents, state, true, DocValueFormat.RAW, meta)
    }

    // a ppl metric asks for one percent: the value is that number, like every other ppl metric
    fun `test a ppl percentile is one number`() {
        val v = value(percentiles(95.0, meta = mapOf("ppl" to "percentile(x, 95)"))) as Double
        assertEquals(95.0, v, 1.5)
    }

    fun `test a ppl percentile of an empty group is null`() {
        val v = value(InternalTDigestPercentiles("p", doubleArrayOf(95.0), TDigestState(100.0), true, DocValueFormat.RAW, mapOf("ppl" to "percentile(x, 95)")))
        assertNull(v)
    }

    // a plain transform percentiles keeps its {"percent": value} object
    fun `test a plain percentiles aggregation is unchanged`() {
        val v = value(percentiles(50.0, 95.0, meta = null)) as Map<*, *>
        assertEquals(setOf("50.0", "95.0"), v.keys)
    }
}
