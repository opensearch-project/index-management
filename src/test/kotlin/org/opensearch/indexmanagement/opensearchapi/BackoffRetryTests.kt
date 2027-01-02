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
        val callNanos = mutableListOf<Long>()
        var lastRejection: OpenSearchRejectedExecutionException? = null
        val thrown =
            expectThrows(OpenSearchRejectedExecutionException::class.java) {
                runBlocking {
                    policy.retry(logger) { currentBackoff ->
                        backoffs.add(currentBackoff)
                        callNanos.add(System.nanoTime())
                        check(backoffs.size < CALL_CAP) { "retry made ${backoffs.size} calls with a backoff of 2 retries" }
                        throw OpenSearchRejectedExecutionException("rejected call ${backoffs.size}").also { lastRejection = it }
                    }
                }
            }
        assertEquals(listOf(TimeValue.ZERO, backoff, backoff), backoffs)
        assertSame(lastRejection, thrown)
        val waitsMillis = callNanos.zipWithNext { before, after -> TimeUnit.NANOSECONDS.toMillis(after - before) }
        assertTrue("retry waits $waitsMillis ms, expected at least ${backoff.millis} ms each", waitsMillis.all { it >= backoff.millis })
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
        val unavailable = OpenSearchStatusException("unavailable", RestStatus.SERVICE_UNAVAILABLE)
        assertEquals(3, callsUntilThrown(unavailable, emptyList()))
    }

    fun `test another status is retried only when retryOn holds it`() {
        val conflict = OpenSearchStatusException("conflict", RestStatus.CONFLICT)
        assertEquals(1, callsUntilThrown(conflict, emptyList()))
        assertEquals(3, callsUntilThrown(conflict, listOf(RestStatus.CONFLICT)))
    }

    private fun callsUntilThrown(failure: OpenSearchStatusException, retryOn: List<RestStatus>): Int {
        var calls = 0
        val thrown =
            expectThrows(OpenSearchStatusException::class.java) {
                runBlocking {
                    policy.retry(logger, retryOn) {
                        calls++
                        check(calls < CALL_CAP) { "retry made $calls calls with a backoff of 2 retries" }
                        throw failure
                    }
                }
            }
        assertSame(failure, thrown)
        return calls
    }

    companion object {
        private const val CALL_CAP = 10
    }
}
