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
import com.nhaarman.mockitokotlin2.verifyBlocking
import com.nhaarman.mockitokotlin2.whenever
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import org.junit.Before
import org.opensearch.OpenSearchException
import org.opensearch.action.search.SearchRequest
import org.opensearch.action.search.SearchResponse
import org.opensearch.action.search.TransportSearchAction.SEARCH_CANCEL_AFTER_TIME_INTERVAL_SETTING
import org.opensearch.cluster.service.ClusterService
import org.opensearch.common.settings.ClusterSettings
import org.opensearch.common.settings.Settings
import org.opensearch.common.unit.TimeValue
import org.opensearch.core.action.ActionListener
import org.opensearch.core.index.shard.ShardId
import org.opensearch.indexmanagement.transform.exceptions.TransformSearchServiceException
import org.opensearch.indexmanagement.transform.model.ShardNewDocuments
import org.opensearch.indexmanagement.transform.model.Transform
import org.opensearch.indexmanagement.transform.settings.TransformSettings.Companion.TRANSFORM_JOB_SEARCH_BACKOFF_COUNT
import org.opensearch.indexmanagement.transform.settings.TransformSettings.Companion.TRANSFORM_JOB_SEARCH_BACKOFF_MILLIS
import org.opensearch.indexmanagement.transform.util.TransformContext
import org.opensearch.indexmanagement.transform.util.TransformLockManager
import org.opensearch.jobscheduler.spi.LockModel
import org.opensearch.test.OpenSearchTestCase
import org.opensearch.transport.client.Client
import java.time.Instant
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicReference

class TransformSearchServiceTimeoutTests : OpenSearchTestCase() {
    private lateinit var client: Client
    private lateinit var lockManager: TransformLockManager
    private lateinit var searchService: TransformSearchService
    private lateinit var transform: Transform
    private val shard = ShardNewDocuments(ShardId("source", "uuid", 0), null, 10)
    private val lock = LockModel(".opendistro-ism-config", "transform", Instant.now(), Transform.LOCK_DURATION_SECONDS, false)

    @Before
    fun setup() {
        client = mock()
        lockManager = mock()
        val clusterService: ClusterService = mock()
        val settings = setOf(TRANSFORM_JOB_SEARCH_BACKOFF_MILLIS, TRANSFORM_JOB_SEARCH_BACKOFF_COUNT, SEARCH_CANCEL_AFTER_TIME_INTERVAL_SETTING)
        whenever(clusterService.clusterSettings).thenReturn(ClusterSettings(Settings.EMPTY, settings))
        searchService = TransformSearchService(Settings.EMPTY, clusterService, client)
        transform = randomTransform()
    }

    fun `test a lost lock ends the modified buckets search without a search`() {
        whenever(lockManager.lock).thenReturn(null)
        whenever(lockManager.lockExpirationInSeconds()).thenReturn(null)

        val failure = modifiedBucketsFailure()

        assertTrue("expected TransformSearchServiceException, got $failure", failure is TransformSearchServiceException)
        verify(client, never()).search(any(), any())
        verifyBlocking(lockManager, never()) { renewLockForScheduledJob() }
    }

    fun `test a lock with under 60 seconds left is renewed once before the search`() {
        whenever(lockManager.lock).thenReturn(lock)
        whenever(lockManager.lockExpirationInSeconds()).thenReturn(30L, Transform.LOCK_DURATION_SECONDS)
        runBlocking { whenever(lockManager.renewLockForScheduledJob()).thenReturn(lock) }
        val searchFailure = OpenSearchException("search failed after the request was built")
        doAnswer { it.getArgument<ActionListener<SearchResponse>>(1).onFailure(searchFailure) }
            .whenever(client).search(any(), any())

        val failure = modifiedBucketsFailure()

        assertSame(searchFailure, failure.cause)
        verifyBlocking(lockManager, times(1)) { renewLockForScheduledJob() }
        val request = argumentCaptor<SearchRequest>()
        verify(client, times(1)).search(request.capture(), any())
        assertEquals(TimeValue.timeValueSeconds(Transform.LOCK_DURATION_SECONDS - 60), request.firstValue.cancelAfterTimeInterval)
    }

    fun `test a failed lock renewal ends the modified buckets search without a search`() {
        whenever(lockManager.lock).thenReturn(lock)
        whenever(lockManager.lockExpirationInSeconds()).thenReturn(30L)
        runBlocking { whenever(lockManager.renewLockForScheduledJob()).thenReturn(null) }

        val failure = modifiedBucketsFailure()

        assertTrue("expected TransformSearchServiceException, got $failure", failure is TransformSearchServiceException)
        verifyBlocking(lockManager, times(1)) { renewLockForScheduledJob() }
        verify(client, never()).search(any(), any())
    }

    fun `test a renewed lock that still expires within 60 seconds ends the search without a search`() {
        whenever(lockManager.lock).thenReturn(lock)
        whenever(lockManager.lockExpirationInSeconds()).thenReturn(30L)
        runBlocking { whenever(lockManager.renewLockForScheduledJob()).thenReturn(lock) }

        val failure = modifiedBucketsFailure()

        assertTrue("expected TransformSearchServiceException, got $failure", failure is TransformSearchServiceException)
        verifyBlocking(lockManager, times(1)) { renewLockForScheduledJob() }
        verify(client, never()).search(any(), any())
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
        return checkNotNull(failure.get()) { "getShardLevelModifiedBuckets returned buckets instead of failing" }
    }

    companion object {
        private const val CALL_BOUND_SECONDS = 10L
    }
}
