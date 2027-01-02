/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.indexmanagement.opensearchapi

import kotlinx.coroutines.runBlocking
import org.opensearch.OpenSearchStatusException
import org.opensearch.action.bulk.BackoffPolicy
import org.opensearch.common.unit.TimeValue
import org.opensearch.core.concurrency.OpenSearchRejectedExecutionException
import org.opensearch.core.rest.RestStatus
import org.opensearch.test.OpenSearchTestCase
import java.util.concurrent.TimeUnit

class BackoffRetryTests : OpenSearchTestCase() {
    private val backoff = TimeValue.timeValueMillis(50)
    private val policy = BackoffPolicy.constantBackoff(backoff, 2)

    fun `test a rejection is rethrown once the backoff ends`() {
        val backoffs = mutableListOf<TimeValue>()
        var lastRejection: OpenSearchRejectedExecutionException? = null
        val start = System.nanoTime()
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
        val waitedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start)
        assertEquals(listOf(TimeValue.ZERO, backoff, backoff), backoffs)
        assertSame(lastRejection, thrown)
        assertTrue("retry waited $waitedMillis ms, expected at least ${2 * backoff.millis} ms", waitedMillis >= 2 * backoff.millis)
    }

    fun `test a rejection is retried until a call succeeds`() {
        var calls = 0
        runBlocking {
            policy.retry(logger) {
                calls++
                if (calls < 3) throw OpenSearchRejectedExecutionException("rejected call $calls")
            }
        }
        assertEquals(3, calls)
    }

    fun `test a retryable status is rethrown once the backoff ends`() {
        var calls = 0
        val unavailable = OpenSearchStatusException("unavailable", RestStatus.SERVICE_UNAVAILABLE)
        val thrown =
            expectThrows(OpenSearchStatusException::class.java) {
                runBlocking {
                    policy.retry(logger) {
                        calls++
                        check(calls < CALL_CAP) { "retry made $calls calls with a backoff of 2 retries" }
                        throw unavailable
                    }
                }
            }
        assertSame(unavailable, thrown)
        assertEquals(3, calls)
    }

    companion object {
        private const val CALL_CAP = 10
    }
}
