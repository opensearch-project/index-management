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
import org.opensearch.search.aggregations.metrics.internalCardinalityOf
import org.opensearch.test.OpenSearchTestCase

class TransformAggregationValueTests : OpenSearchTestCase() {
    private fun value(agg: org.opensearch.search.aggregations.Aggregation, dateFields: Map<String, Any> = emptyMap()) =
        TransformSearchService.getAggregationValue(agg, dateFields)

    // A group with no value for the field: avg is 0/0, max is -Infinity, min is +Infinity. Written as the strings
    // "NaN" / "-Infinity" into a float field today; null is what PPL returns for the same group.
    fun `test an all-null group has null avg min and max`() {
        assertNull(value(InternalAvg("a", 0.0, 0L, DocValueFormat.RAW, emptyMap())))
        assertNull(value(InternalMax("m", Double.NEGATIVE_INFINITY, DocValueFormat.RAW, emptyMap())))
        assertNull(value(InternalMin("m", Double.POSITIVE_INFINITY, DocValueFormat.RAW, emptyMap())))
    }

    fun `test an all-null group on a date target field is null, not epoch 0`() {
        assertNull(value(InternalMax("d", Double.NEGATIVE_INFINITY, DocValueFormat.RAW, emptyMap()), mapOf("d" to "x")))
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
}
