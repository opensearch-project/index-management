/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.indexmanagement.opensearchapi

import kotlinx.coroutines.runBlocking
import org.apache.logging.log4j.LogManager
import org.opensearch.action.bulk.BackoffPolicy
import org.opensearch.common.unit.TimeValue
import org.opensearch.core.concurrency.OpenSearchRejectedExecutionException
import org.opensearch.test.OpenSearchTestCase

class BackoffRetryTests : OpenSearchTestCase() {
    private val logger = LogManager.getLogger(javaClass)
    private val backoff = TimeValue.timeValueMillis(1)
    private val policy = BackoffPolicy.constantBackoff(backoff, 2)

    fun `test a rejection is rethrown once the backoff ends`() {
        val backoffs = mutableListOf<TimeValue>()
        var lastRejection: OpenSearchRejectedExecutionException? = null
        val thrown =
            expectThrows(OpenSearchRejectedExecutionException::class.java) {
                runBlocking {
                    policy.retry(logger) { currentBackoff ->
                        backoffs.add(currentBackoff)
                        check(backoffs.size < CALL_CAP) { "retry made ${backoffs.size} calls with a backoff of 2 retries" }
                        throw OpenSearchRejectedExecutionException("rejected call ${backoffs.size}").also { lastRejection = it }
                    }
                }
            }
        assertEquals(listOf(TimeValue.ZERO, backoff, backoff), backoffs)
        assertSame(lastRejection, thrown)
    }

    fun `test a rejection is retried until a call succeeds`() {
        var calls = 0
        val result =
            runBlocking {
                policy.retry(logger) {
                    calls++
                    if (calls < 3) throw OpenSearchRejectedExecutionException("rejected call $calls")
                    "indexed"
                }
            }
        assertEquals("indexed", result)
        assertEquals(3, calls)
    }

    companion object {
        private const val CALL_CAP = 10
    }
}
