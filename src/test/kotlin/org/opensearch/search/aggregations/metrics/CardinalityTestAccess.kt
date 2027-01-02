/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.search.aggregations.metrics

import org.opensearch.common.util.BigArrays

// InternalCardinality's constructor is package-private; this test-only helper lives in its package to reach it.
fun internalCardinalityOf(name: String, vararg hashes: Long): InternalCardinality {
    val hll = HyperLogLogPlusPlus(14, BigArrays.NON_RECYCLING_INSTANCE, 1)
    hashes.forEach { hll.collect(0, it) }
    return InternalCardinality(name, hll, emptyMap())
}
