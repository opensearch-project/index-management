/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.indexmanagement.transform

import com.nhaarman.mockitokotlin2.any
import com.nhaarman.mockitokotlin2.argumentCaptor
import com.nhaarman.mockitokotlin2.doAnswer
import com.nhaarman.mockitokotlin2.mock
import com.nhaarman.mockitokotlin2.never
import com.nhaarman.mockitokotlin2.times
import com.nhaarman.mockitokotlin2.verify
import com.nhaarman.mockitokotlin2.whenever
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import org.junit.Before
import org.opensearch.OpenSearchException
import org.opensearch.OpenSearchStatusException
import org.opensearch.action.search.SearchRequest
import org.opensearch.action.search.SearchResponse
import org.opensearch.action.search.TransportSearchAction.SEARCH_CANCEL_AFTER_TIME_INTERVAL_SETTING
import org.opensearch.cluster.service.ClusterService
import org.opensearch.common.settings.ClusterSettings
import org.opensearch.common.settings.Settings
import org.opensearch.core.action.ActionListener
import org.opensearch.core.index.shard.ShardId
import org.opensearch.core.rest.RestStatus
import org.opensearch.indexmanagement.transform.TransformSearchService.Companion.lostLockErrorMessage
import org.opensearch.indexmanagement.transform.TransformSearchService.Companion.shortLockErrorMessage
import org.opensearch.indexmanagement.transform.model.ShardNewDocuments
import org.opensearch.indexmanagement.transform.model.Transform
import org.opensearch.indexmanagement.transform.settings.TransformSettings.Companion.TRANSFORM_JOB_SEARCH_BACKOFF_COUNT
import org.opensearch.indexmanagement.transform.settings.TransformSettings.Companion.TRANSFORM_JOB_SEARCH_BACKOFF_MILLIS
import org.opensearch.indexmanagement.transform.util.TransformContext
import org.opensearch.indexmanagement.transform.util.TransformLockManager
import org.opensearch.jobscheduler.spi.JobDocVersion
import org.opensearch.jobscheduler.spi.JobExecutionContext
import org.opensearch.jobscheduler.spi.LockModel
import org.opensearch.jobscheduler.spi.utils.LockService
import org.opensearch.test.OpenSearchTestCase
import org.opensearch.transport.client.Client
import java.time.Instant
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicReference

class TransformSearchServiceTimeoutTests : OpenSearchTestCase() {
    private lateinit var client: Client
    private lateinit var lockService: LockService
    private lateinit var lockManager: TransformLockManager
    private lateinit var searchService: TransformSearchService
    private lateinit var transform: Transform
    private val shard = ShardNewDocuments(ShardId("source", "uuid", 0), null, 10)
    private val searchFailure = OpenSearchException("the test fails every search")

    @Before
    fun setup() {
        client = mock()
        doAnswer { it.getArgument<ActionListener<SearchResponse>>(1).onFailure(searchFailure) }
            .whenever(client).search(any(), any())
        lockService = mock()
        doAnswer { it.getArgument<ActionListener<Boolean>>(1).onResponse(true) }.whenever(lockService).release(any(), any())
        transform = randomTransform()
        val context = JobExecutionContext(Instant.now(), JobDocVersion(1, 0, 1), lockService, ".opendistro-ism-config", transform.id)
        lockManager = TransformLockManager(transform, context)
        val clusterService: ClusterService = mock()
        val settings = setOf(TRANSFORM_JOB_SEARCH_BACKOFF_MILLIS, TRANSFORM_JOB_SEARCH_BACKOFF_COUNT, SEARCH_CANCEL_AFTER_TIME_INTERVAL_SETTING)
        whenever(clusterService.clusterSettings).thenReturn(ClusterSettings(Settings.EMPTY, settings))
        val fastRetries = Settings.builder().put(TRANSFORM_JOB_SEARCH_BACKOFF_MILLIS.key, "1ms").build()
        searchService = TransformSearchService(fastRetries, clusterService, client)
    }

    fun `test a lock with over 60 seconds left is not renewed before the search`() {
        holdLock(secondsLeft = 75)
        renewLockTo(lockWithSecondsLeft(Transform.LOCK_DURATION_SECONDS))

        modifiedBucketsFailure()

        verify(lockService, never()).renewLock(any(), any())
        assertSearchTimeoutNear(15, searchRequests(1).single())
    }

    fun `test a lock with under 60 seconds left is renewed once before the search`() {
        holdLock(secondsLeft = 45)
        renewLockTo(lockWithSecondsLeft(Transform.LOCK_DURATION_SECONDS))

        val failure = modifiedBucketsFailure()

        assertSame(searchFailure, failure.cause)
        verify(lockService, times(1)).renewLock(any(), any())
        assertSearchTimeoutNear(Transform.LOCK_DURATION_SECONDS - 60, searchRequests(1).single())
    }

    fun `test a failed lock renewal drops the lock and ends the search without a search`() {
        holdLock(secondsLeft = 45)
        failLockRenewal()

        val failure = modifiedBucketsFailure()

        assertEquals(lostLockErrorMessage, failure.message)
        assertNull("a failed renewal must drop the lock so the runner leaves the job enabled", lockManager.lock)
        verify(lockService, times(1)).release(any(), any())
        searchRequests(0)
    }

    fun `test a renewed lock that still expires within 60 seconds ends the search without a search`() {
        holdLock(secondsLeft = 45)
        renewLockTo(lockWithSecondsLeft(45))

        val failure = modifiedBucketsFailure()

        assertEquals(shortLockErrorMessage, failure.message)
        verify(lockService, times(1)).renewLock(any(), any())
        searchRequests(0)
    }

    fun `test a lock lost after a timed out search ends the retries without a second search`() {
        holdLock(secondsLeft = Transform.LOCK_DURATION_SECONDS)
        failLockRenewal()
        val timedOut = OpenSearchStatusException("timed out", RestStatus.REQUEST_TIMEOUT)
        doAnswer { it.getArgument<ActionListener<SearchResponse>>(1).onFailure(timedOut) }.whenever(client).search(any(), any())

        val failure = modifiedBucketsFailure()

        assertEquals(lostLockErrorMessage, failure.message)
        assertNull(lockManager.lock)
        verify(lockService, times(1)).renewLock(any(), any())
        searchRequests(1)
    }

    private fun lockWithSecondsLeft(secondsLeft: Long) =
        LockModel(
            ".opendistro-ism-config",
            transform.id,
            Instant.now().minusSeconds(Transform.LOCK_DURATION_SECONDS - secondsLeft),
            Transform.LOCK_DURATION_SECONDS,
            false,
        )

    private fun holdLock(secondsLeft: Long) {
        val held = lockWithSecondsLeft(secondsLeft)
        doAnswer { it.getArgument<ActionListener<LockModel?>>(2).onResponse(held) }.whenever(lockService).acquireLock(any(), any(), any())
        runBlocking { lockManager.acquireLockForScheduledJob() }
        assertSame(held, lockManager.lock)
    }

    private fun renewLockTo(renewed: LockModel) {
        doAnswer { it.getArgument<ActionListener<LockModel>>(1).onResponse(renewed) }.whenever(lockService).renewLock(any(), any())
    }

    private fun failLockRenewal() {
        val renewalFailure = IllegalStateException("the lock service failed the renewal")
        doAnswer { it.getArgument<ActionListener<LockModel>>(1).onFailure(renewalFailure) }.whenever(lockService).renewLock(any(), any())
    }

    private fun searchRequests(expected: Int): List<SearchRequest> {
        val requests = argumentCaptor<SearchRequest>()
        verify(client, times(expected)).search(requests.capture(), any())
        return requests.allValues
    }

    // The lock manager reads the wall clock, so the timeout may be a few seconds under the value computed when the lock was made.
    private fun assertSearchTimeoutNear(expectedSeconds: Long, request: SearchRequest) {
        val seconds = request.cancelAfterTimeInterval.seconds
        assertTrue("search timeout $seconds s, expected about $expectedSeconds s", seconds in expectedSeconds - CLOCK_SLACK_SECONDS..expectedSeconds)
    }

    // The search waits in suspendCoroutine, which no coroutine timeout can cancel, so the wait is bounded by a latch.
    private fun modifiedBucketsFailure(): Throwable {
        val failure = AtomicReference<Throwable>()
        val returned = CountDownLatch(1)
        val call =
            CoroutineScope(Dispatchers.Unconfined).launch {
                try {
                    searchService.getShardLevelModifiedBuckets(transform, null, shard, TransformContext(lockManager))
                } catch (e: Exception) {
                    failure.set(e)
                } finally {
                    returned.countDown()
                }
            }
        val ended = returned.await(CALL_BOUND_SECONDS, TimeUnit.SECONDS)
        call.cancel()
        assertTrue("getShardLevelModifiedBuckets did not return within $CALL_BOUND_SECONDS seconds", ended)
        return checkNotNull(failure.get()) { "getShardLevelModifiedBuckets did not throw an Exception" }
    }

    companion object {
        private const val CALL_BOUND_SECONDS = 10L
        private const val CLOCK_SLACK_SECONDS = 10L
    }
}
