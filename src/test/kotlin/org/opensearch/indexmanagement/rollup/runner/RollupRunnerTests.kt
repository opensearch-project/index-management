/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.indexmanagement.rollup.runner

import com.carrotsearch.randomizedtesting.annotations.ThreadLeakScope
import com.nhaarman.mockitokotlin2.any
import com.nhaarman.mockitokotlin2.anyOrNull
import com.nhaarman.mockitokotlin2.doAnswer
import com.nhaarman.mockitokotlin2.doReturn
import com.nhaarman.mockitokotlin2.doThrow
import com.nhaarman.mockitokotlin2.mock
import com.nhaarman.mockitokotlin2.stub
import com.nhaarman.mockitokotlin2.whenever
import kotlinx.coroutines.job
import kotlinx.coroutines.joinAll
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.junit.Before
import org.opensearch.cluster.ClusterName
import org.opensearch.cluster.ClusterState
import org.opensearch.cluster.service.ClusterService
import org.opensearch.common.settings.Settings
import org.opensearch.common.util.concurrent.ThreadContext
import org.opensearch.core.action.ActionListener
import org.opensearch.core.action.ActionResponse
import org.opensearch.core.rest.RestStatus
import org.opensearch.indexmanagement.IndexManagementPlugin.Companion.INDEX_MANAGEMENT_INDEX
import org.opensearch.indexmanagement.indexstatemanagement.SkipExecution
import org.opensearch.indexmanagement.rollup.MetadataResult
import org.opensearch.indexmanagement.rollup.RollupMapperService
import org.opensearch.indexmanagement.rollup.RollupMetadataException
import org.opensearch.indexmanagement.rollup.RollupMetadataService
import org.opensearch.indexmanagement.rollup.RollupRunner
import org.opensearch.indexmanagement.rollup.RollupSearchResult
import org.opensearch.indexmanagement.rollup.RollupSearchService
import org.opensearch.indexmanagement.rollup.action.index.IndexRollupRequest
import org.opensearch.indexmanagement.rollup.action.index.IndexRollupResponse
import org.opensearch.indexmanagement.rollup.model.Rollup
import org.opensearch.indexmanagement.rollup.model.RollupJobValidationResult
import org.opensearch.indexmanagement.rollup.model.RollupMetadata
import org.opensearch.indexmanagement.rollup.model.RollupStats
import org.opensearch.indexmanagement.rollup.randomRollup
import org.opensearch.jobscheduler.spi.JobDocVersion
import org.opensearch.jobscheduler.spi.JobExecutionContext
import org.opensearch.jobscheduler.spi.LockModel
import org.opensearch.jobscheduler.spi.utils.LockService
import org.opensearch.test.OpenSearchTestCase
import org.opensearch.threadpool.ThreadPool
import org.opensearch.transport.client.Client
import java.time.Instant
import java.util.concurrent.CopyOnWriteArrayList

@ThreadLeakScope(ThreadLeakScope.Scope.NONE)
class RollupRunnerTests : OpenSearchTestCase() {
    private lateinit var job: Rollup
    private lateinit var metadata: RollupMetadata
    private lateinit var acquiredLock: LockModel
    private lateinit var lockService: LockService
    private lateinit var context: JobExecutionContext
    private lateinit var metadataService: RollupMetadataService
    private lateinit var searchService: RollupSearchService
    private lateinit var mapperService: RollupMapperService
    private lateinit var client: Client
    private val releasedLocks = CopyOnWriteArrayList<LockModel>()
    private val calls = CopyOnWriteArrayList<String>()

    @Before
    fun setup() {
        assertTrue("a run from an earlier test is still active", RollupRunner.coroutineContext.job.children.none())
        releasedLocks.clear()
        calls.clear()
        job = randomRollup().copy(enabled = true, jobEnabledTime = Instant.now(), metadataID = "metadata-id", continuous = false)
        metadata =
            RollupMetadata(
                id = "metadata-id", rollupID = job.id, lastUpdatedTime = Instant.now(),
                status = RollupMetadata.Status.STARTED, stats = RollupStats(0, 0, 0, 0, 0),
            )
        acquiredLock = LockModel(INDEX_MANAGEMENT_INDEX, job.id, Instant.now(), 1800L, false, 1L, 1L)

        lockService = mock()
        doAnswer {
            calls.add("acquire")
            @Suppress("UNCHECKED_CAST")
            (it.arguments[2] as ActionListener<LockModel?>).onResponse(acquiredLock)
        }.whenever(lockService).acquireLock(any(), any(), any())
        doAnswer {
            calls.add("renew")
            val lock = it.arguments[0] as LockModel
            @Suppress("UNCHECKED_CAST")
            (it.arguments[1] as ActionListener<LockModel?>).onResponse(LockModel(lock, lock.seqNo + 1, lock.primaryTerm))
        }.whenever(lockService).renewLock(any(), any())
        doAnswer {
            calls.add("release")
            releasedLocks.add(it.arguments[0] as LockModel)
            @Suppress("UNCHECKED_CAST")
            (it.arguments[1] as ActionListener<Boolean>).onResponse(true)
        }.whenever(lockService).release(any(), any())
        context = JobExecutionContext(Instant.now(), JobDocVersion(1L, 1L, 0L), lockService, INDEX_MANAGEMENT_INDEX, job.id)

        metadataService =
            mock {
                onBlocking { getExistingMetadata(any()) } doReturn MetadataResult.Success(metadata)
                onBlocking { init(any()) } doReturn MetadataResult.Success(metadata)
                onBlocking { updateMetadata(any<RollupMetadata>()) } doReturn metadata
                onBlocking { setFailedMetadata(any(), any(), anyOrNull()) } doAnswer {
                    calls.add("setFailedMetadata")
                    MetadataResult.Success(metadata)
                }
            }
        mapperService =
            mock {
                onBlocking { isSourceIndexValid(any()) } doReturn RollupJobValidationResult.Valid
                onBlocking { attemptCreateRollupTargetIndex(any(), any()) } doReturn RollupJobValidationResult.Valid
            }
        // A run checks shouldProcessRollup once before it takes the lock, then once before each pass of its outer while loop
        searchService =
            mock {
                on { shouldProcessRollup(any(), anyOrNull()) }.doReturn(true, true, false)
                onBlocking { executeCompositeSearch(any(), any(), any()) } doReturn
                    RollupSearchResult.Failure(cause = IllegalStateException("search failed"))
            }
        client = mock()
        doAnswer {
            val request = it.arguments[1]
            if (request is IndexRollupRequest) {
                calls.add("indexRollup enabled=${request.rollup.enabled}")
                @Suppress("UNCHECKED_CAST")
                (it.arguments[2] as ActionListener<IndexRollupResponse>)
                    .onResponse(IndexRollupResponse(request.rollup.id, 1L, 1L, 1L, RestStatus.OK, request.rollup))
            } else {
                (it.arguments[2] as ActionListener<*>).onFailure(IllegalStateException("no cluster in this test"))
            }
        }.whenever(client).execute(any(), any(), any<ActionListener<ActionResponse>>())

        val clusterService: ClusterService = mock { on { state() } doReturn ClusterState.builder(ClusterName.DEFAULT).build() }
        val threadPool: ThreadPool = mock { on { threadContext } doReturn ThreadContext(Settings.EMPTY) }
        RollupRunner
            .registerClusterService(clusterService)
            .registerClient(client)
            .registerSettings(Settings.EMPTY)
            .registerThreadPool(threadPool)
            .registerMapperService(mapperService)
            .registerSearcher(searchService)
            .registerMetadataServices(metadataService)
            .registerClusterConfigurationProvider(mock<SkipExecution>())
    }

    private fun runJobAndWait(): List<Throwable> {
        val uncaught = CopyOnWriteArrayList<Throwable>()
        // runJob launches the run on the runner's own scope, so an error that escapes the run reaches the default handler,
        // where the test framework would count it as a failure of the test
        val previous = Thread.getDefaultUncaughtExceptionHandler()
        Thread.setDefaultUncaughtExceptionHandler { _, e -> uncaught.add(e) }
        try {
            RollupRunner.runJob(job, context)
            runBlocking { withTimeout(RUN_TIMEOUT_MILLIS) { RollupRunner.coroutineContext.job.children.toList().joinAll() } }
        } finally {
            Thread.setDefaultUncaughtExceptionHandler(previous)
        }
        return uncaught
    }

    private fun assertReleasedOnlyTheLockAfter(renewals: Int) {
        assertEquals("lock calls", listOf("acquire") + List(renewals) { "renew" } + "release", calls.filter { it in LOCK_CALLS })
        assertEquals("seqNo of each released lock", listOf(acquiredLock.seqNo + renewals), releasedLocks.map { it.seqNo })
    }

    private fun assertEscaped(expected: Throwable, uncaught: List<Throwable>) {
        // Coroutines may rethrow a copy of the error with the original as its cause
        assertTrue("expected $expected to escape the run, got $uncaught", uncaught.size == 1 && generateSequence(uncaught[0]) { it.cause }.any { it === expected })
    }

    fun `test a throw after the lock is acquired releases the lock`() {
        val boom = IllegalStateException("boom")
        mapperService.stub { onBlocking { isSourceIndexValid(any()) } doThrow boom }

        val uncaught = runJobAndWait()

        assertEscaped(boom, uncaught)
        assertReleasedOnlyTheLockAfter(renewals = 0)
    }

    fun `test a failed metadata write after the lock of an invalid job is acquired releases the lock`() {
        whenever(searchService.shouldProcessRollup(any(), anyOrNull())).doReturn(false)
        mapperService.stub { onBlocking { isSourceIndexValid(any()) } doReturn RollupJobValidationResult.Invalid("no source index") }
        val writeFailure = IllegalStateException("metadata write failed")
        metadataService.stub {
            onBlocking { setFailedMetadata(any(), any(), anyOrNull()) } doAnswer {
                calls.add("setFailedMetadata")
                MetadataResult.Failure(cause = writeFailure)
            }
        }

        val uncaught = runJobAndWait()

        assertEscaped(writeFailure, uncaught)
        assertEquals(listOf("acquire", "setFailedMetadata", "release"), calls)
        assertReleasedOnlyTheLockAfter(renewals = 0)
    }

    fun `test a throw after a lock renewal releases the renewed lock`() {
        val boom = IllegalStateException("boom")
        whenever(searchService.shouldProcessRollup(any(), anyOrNull())).thenReturn(true, true).thenThrow(boom)

        val uncaught = runJobAndWait()

        assertEscaped(boom, uncaught)
        assertReleasedOnlyTheLockAfter(renewals = 1)
    }

    fun `test an error after a lock renewal releases the renewed lock`() {
        val error = AssertionError("boom")
        whenever(searchService.shouldProcessRollup(any(), anyOrNull())).doReturn(true, true, true, false)
        searchService.stub {
            onBlocking { executeCompositeSearch(any(), any(), any()) }
                .thenReturn(RollupSearchResult.Failure(cause = IllegalStateException("search failed")))
                .thenThrow(error)
        }

        val uncaught = runJobAndWait()

        assertEscaped(error, uncaught)
        assertReleasedOnlyTheLockAfter(renewals = 1)
    }

    fun `test a cancelled run releases the lock`() {
        mapperService.stub {
            onBlocking { isSourceIndexValid(any()) } doAnswer {
                RollupRunner.coroutineContext.job.children.single().cancel()
                RollupJobValidationResult.Valid
            }
        }

        val uncaught = runJobAndWait()

        assertEquals("a cancelled run reports nothing", emptyList<Throwable>(), uncaught)
        assertReleasedOnlyTheLockAfter(renewals = 0)
    }

    fun `test a run that ends after a lock renewal releases only the renewed lock`() {
        val uncaught = runJobAndWait()

        assertEquals(emptyList<Throwable>(), uncaught)
        assertReleasedOnlyTheLockAfter(renewals = 1)
    }

    fun `test a failure that the run catches after two lock renewals releases only the newest lock`() {
        whenever(searchService.shouldProcessRollup(any(), anyOrNull())).doReturn(true, true, true, true, false)
        searchService.stub {
            onBlocking { executeCompositeSearch(any(), any(), any()) }
                .thenReturn(RollupSearchResult.Failure(cause = IllegalStateException("search failed")))
                .thenReturn(RollupSearchResult.Failure(cause = IllegalStateException("search failed")))
                .thenThrow(IllegalStateException("search threw"))
        }

        val uncaught = runJobAndWait()

        assertEquals(emptyList<Throwable>(), uncaught)
        assertReleasedOnlyTheLockAfter(renewals = 2)
    }

    fun `test a failed lock renewal releases the lock once`() {
        doAnswer {
            (it.arguments[1] as ActionListener<*>).onFailure(IllegalStateException("renew failed"))
        }.whenever(lockService).renewLock(any(), any())

        val uncaught = runJobAndWait()

        assertEquals(emptyList<Throwable>(), uncaught)
        assertReleasedOnlyTheLockAfter(renewals = 0)
    }

    fun `test a metadata exception after a lock renewal releases the renewed lock once`() {
        whenever(searchService.shouldProcessRollup(any(), anyOrNull())).doReturn(true, true, true, false)
        metadataService.stub {
            onBlocking { updateMetadata(any<RollupMetadata>()) }
                .thenReturn(metadata)
                .thenAnswer { throw RollupMetadataException("metadata write failed", null) }
        }

        val uncaught = runJobAndWait()

        assertEquals(emptyList<Throwable>(), uncaught)
        assertReleasedOnlyTheLockAfter(renewals = 1)
    }

    fun `test a run that gets no lock releases nothing`() {
        doAnswer {
            calls.add("acquire")
            @Suppress("UNCHECKED_CAST")
            (it.arguments[2] as ActionListener<LockModel?>).onResponse(null)
        }.whenever(lockService).acquireLock(any(), any(), any())

        val uncaught = runJobAndWait()

        assertEquals(emptyList<Throwable>(), uncaught)
        assertEquals(listOf("acquire"), calls)
        assertEquals(emptyList<LockModel>(), releasedLocks)
    }

    fun `test a run that returns early releases the lock once`() {
        metadataService.stub { onBlocking { init(any()) } doReturn MetadataResult.NoMetadata }

        val uncaught = runJobAndWait()

        assertEquals(emptyList<Throwable>(), uncaught)
        assertReleasedOnlyTheLockAfter(renewals = 0)
    }

    fun `test disabling an invalid job releases the lock once`() {
        whenever(searchService.shouldProcessRollup(any(), anyOrNull())).doReturn(false)
        mapperService.stub { onBlocking { isSourceIndexValid(any()) } doReturn RollupJobValidationResult.Invalid("no source index") }

        val uncaught = runJobAndWait()

        assertEquals(emptyList<Throwable>(), uncaught)
        assertEquals(listOf("acquire", "setFailedMetadata", "indexRollup enabled=false", "release"), calls)
        assertReleasedOnlyTheLockAfter(renewals = 0)
    }

    fun `test a failed disable of an invalid job releases the lock once`() {
        whenever(searchService.shouldProcessRollup(any(), anyOrNull())).doReturn(false)
        mapperService.stub { onBlocking { isSourceIndexValid(any()) } doReturn RollupJobValidationResult.Invalid("no source index") }
        doAnswer {
            calls.add("indexRollup enabled=${(it.arguments[1] as IndexRollupRequest).rollup.enabled}")
            (it.arguments[2] as ActionListener<*>).onFailure(IllegalStateException("job update failed"))
        }.whenever(client).execute(any(), any(), any<ActionListener<ActionResponse>>())

        val uncaught = runJobAndWait()

        assertEquals(emptyList<Throwable>(), uncaught)
        assertEquals(listOf("acquire", "setFailedMetadata", "indexRollup enabled=false", "setFailedMetadata", "release"), calls)
        assertReleasedOnlyTheLockAfter(renewals = 0)
    }

    companion object {
        private const val RUN_TIMEOUT_MILLIS = 10_000L
        private val LOCK_CALLS = setOf("acquire", "renew", "release")
    }
}
