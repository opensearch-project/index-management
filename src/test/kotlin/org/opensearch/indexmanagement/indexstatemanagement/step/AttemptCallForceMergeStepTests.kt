/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.indexmanagement.indexstatemanagement.step

import com.carrotsearch.randomizedtesting.annotations.ThreadLeakScope
import com.nhaarman.mockitokotlin2.any
import com.nhaarman.mockitokotlin2.doAnswer
import com.nhaarman.mockitokotlin2.doReturn
import com.nhaarman.mockitokotlin2.mock
import com.nhaarman.mockitokotlin2.whenever
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.opensearch.action.admin.indices.forcemerge.ForceMergeResponse
import org.opensearch.cluster.service.ClusterService
import org.opensearch.common.settings.Settings
import org.opensearch.core.action.ActionListener
import org.opensearch.core.action.support.DefaultShardOperationFailedException
import org.opensearch.core.rest.RestStatus
import org.opensearch.index.IndexNotFoundException
import org.opensearch.indexmanagement.indexstatemanagement.action.ForceMergeAction
import org.opensearch.indexmanagement.indexstatemanagement.step.forcemerge.AttemptCallForceMergeStep
import org.opensearch.indexmanagement.spi.indexstatemanagement.Step
import org.opensearch.indexmanagement.spi.indexstatemanagement.model.ActionMetaData
import org.opensearch.indexmanagement.spi.indexstatemanagement.model.ManagedIndexMetaData
import org.opensearch.indexmanagement.spi.indexstatemanagement.model.StepContext
import org.opensearch.jobscheduler.spi.utils.LockService
import org.opensearch.script.ScriptService
import org.opensearch.test.OpenSearchTestCase
import org.opensearch.transport.client.AdminClient
import org.opensearch.transport.client.Client
import org.opensearch.transport.client.IndicesAdminClient
import java.time.Instant
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicReference

@ThreadLeakScope(ThreadLeakScope.Scope.NONE)
class AttemptCallForceMergeStepTests : OpenSearchTestCase() {
    private val clusterService: ClusterService = mock()
    private val scriptService: ScriptService = mock()
    private val lockService: LockService = mock()
    private val indexName = "test"
    private val metadata =
        ManagedIndexMetaData(
            indexName, "indexUuid", "policy_id", null, null, null, null, null, null, null,
            ActionMetaData(ForceMergeAction.name, Instant.now().toEpochMilli(), 0, false, 0, null, null), null, null, null,
        )

    fun `test a merge that answers in time completes the step without waiting`() {
        val startMillis = System.currentTimeMillis()
        val step = runStep { it.onResponse(response(RestStatus.OK, failedShards = 0)) }

        assertEquals(Step.StepStatus.COMPLETED, step.status())
        assertEquals(AttemptCallForceMergeStep.getSuccessMessage(indexName), step.message())
        assertTrue("an answer in time must not wait", System.currentTimeMillis() - startMillis < FAST_MILLIS)
    }

    fun `test a merge that fails at once fails the step without waiting`() {
        val cause = IndexNotFoundException(indexName)
        val startMillis = System.currentTimeMillis()
        val step = runStep { it.onFailure(cause) }

        assertEquals(Step.StepStatus.FAILED, step.status())
        assertEquals(cause.message, step.info()["cause"])
        assertTrue("a fast failure must not wait", System.currentTimeMillis() - startMillis < FAST_MILLIS)
    }

    fun `test a merge that fails inside the wait bound fails the step`() {
        val step = runStep { listener -> answerLater { listener.onFailure(IndexNotFoundException(indexName)) } }

        assertEquals(Step.StepStatus.FAILED, step.status())
    }

    fun `test a merge with failed shards in time fails the step with each cause`() {
        val step = runStep { it.onResponse(response(RestStatus.INTERNAL_SERVER_ERROR, failedShards = 2)) }

        assertEquals(Step.StepStatus.FAILED, step.status())
        assertEquals(AttemptCallForceMergeStep.getFailedMessage(indexName), step.message())
        assertEquals(RestStatus.INTERNAL_SERVER_ERROR, step.info()["status"])
        assertTrue("each shard failure is in the step info", hasEachCause(step.info()["shard_failures"]))
    }

    fun `test the step stops waiting at its bound for a merge that has not answered`() {
        val startMillis = System.currentTimeMillis()
        val step = runStep { }

        assertEquals(Step.StepStatus.COMPLETED, step.status())
        assertEquals(AttemptCallForceMergeStep.getSuccessfulCallMessage(indexName), step.message())
        assertTrue("the step waited past its bound", System.currentTimeMillis() - startMillis < UPPER_MILLIS)
    }

    fun `test a late exception leaves the step completed with its called message`() {
        val handled = CountDownLatch(1)
        val cause =
            object : IllegalStateException() {
                override val message: String
                    get() = "merge failed late".also { handled.countDown() }
            }
        assertLateAnswerLeavesStepCalled(handled) { it.onFailure(cause) }
    }

    fun `test late failed shards leave the step completed with its called message`() {
        val handled = CountDownLatch(1)
        val answer = response(RestStatus.INTERNAL_SERVER_ERROR, failedShards = 2) { handled.countDown() }
        assertLateAnswerLeavesStepCalled(handled) { it.onResponse(answer) }
    }

    private fun assertLateAnswerLeavesStepCalled(handled: CountDownLatch, lateAnswer: (ActionListener<ForceMergeResponse>) -> Unit) {
        val listener = AtomicReference<ActionListener<ForceMergeResponse>>()
        val step = runStep { listener.set(it) }

        lateAnswer(listener.get())
        assertTrue("the late answer was handled", handled.await(GIVE_UP_MILLIS, TimeUnit.MILLISECONDS))
        assertEquals(Step.StepStatus.COMPLETED, step.status())
        assertEquals(AttemptCallForceMergeStep.getSuccessfulCallMessage(indexName), step.message())
    }

    private fun runStep(onForceMerge: (ActionListener<ForceMergeResponse>) -> Unit): AttemptCallForceMergeStep {
        val indicesAdminClient: IndicesAdminClient =
            mock {
                doAnswer { onForceMerge(it.getArgument(1)) }.whenever(this.mock).forceMerge(any(), any())
            }
        val adminClient: AdminClient = mock { on { indices() } doReturn indicesAdminClient }
        val client: Client = mock { on { admin() } doReturn adminClient }
        val context = StepContext(metadata, clusterService, client, null, null, scriptService, Settings.EMPTY, lockService)
        val step = AttemptCallForceMergeStep(ForceMergeAction(maxNumSegments = 1, index = 0))
        runBlocking { withTimeout(GIVE_UP_MILLIS) { step.preExecute(logger, context).execute() } }
        return step
    }

    private fun answerLater(answer: () -> Unit) {
        CoroutineScope(Dispatchers.Default).launch {
            delay(IN_BOUND_MILLIS)
            answer()
        }
    }

    private fun response(status: RestStatus, failedShards: Int, onRead: () -> Unit = {}): ForceMergeResponse {
        val failures = Array(failedShards) { DefaultShardOperationFailedException(indexName, it, IllegalStateException(causeOf(it))) }
        return mock {
            on { this.status } doReturn status
            on { totalShards } doReturn 3
            on { successfulShards } doReturn 3 - failedShards
            on { this.failedShards } doReturn failedShards
            on { shardFailures } doAnswer {
                onRead()
                failures
            }
        }
    }

    private fun causeOf(shard: Int) = "merge failed on shard $shard"

    private fun hasEachCause(causes: Any?): Boolean =
        causes is List<*> && causes.size == 2 && causes.withIndex().all { (shard, cause) -> cause.toString().contains(causeOf(shard)) }

    private fun AttemptCallForceMergeStep.info(): Map<String, Any> = getUpdatedManagedIndexMetadata(metadata).info!!

    private fun AttemptCallForceMergeStep.status() = getUpdatedManagedIndexMetadata(metadata).stepMetaData?.stepStatus

    private fun AttemptCallForceMergeStep.message() = info()["message"]

    companion object {
        private const val FAST_MILLIS = 4_000L
        private const val IN_BOUND_MILLIS = 5_000L
        private const val UPPER_MILLIS = 15_000L
        private const val GIVE_UP_MILLIS = 60_000L
    }
}
