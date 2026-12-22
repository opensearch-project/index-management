/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.indexmanagement.indexstatemanagement.step

import com.nhaarman.mockitokotlin2.any
import com.nhaarman.mockitokotlin2.doAnswer
import com.nhaarman.mockitokotlin2.doReturn
import com.nhaarman.mockitokotlin2.mock
import com.nhaarman.mockitokotlin2.verify
import com.nhaarman.mockitokotlin2.whenever
import kotlinx.coroutines.runBlocking
import org.junit.Before
import org.mockito.ArgumentMatchers.anyString
import org.mockito.ArgumentMatchers.eq
import org.opensearch.action.admin.indices.rollover.RolloverInfo
import org.opensearch.action.admin.indices.stats.CommonStats
import org.opensearch.action.admin.indices.stats.IndicesStatsResponse
import org.opensearch.cluster.ClusterState
import org.opensearch.cluster.metadata.IndexMetadata
import org.opensearch.cluster.metadata.Metadata
import org.opensearch.cluster.service.ClusterService
import org.opensearch.common.settings.ClusterSettings
import org.opensearch.common.settings.Settings
import org.opensearch.common.unit.TimeValue
import org.opensearch.core.action.ActionListener
import org.opensearch.core.rest.RestStatus
import org.opensearch.index.shard.DocsStats
import org.opensearch.indexmanagement.indexstatemanagement.DefaultIndexMetadataService
import org.opensearch.indexmanagement.indexstatemanagement.IndexMetadataProvider
import org.opensearch.indexmanagement.indexstatemanagement.ManagedIndexRunner
import org.opensearch.indexmanagement.indexstatemanagement.action.TransitionsAction
import org.opensearch.indexmanagement.indexstatemanagement.model.Conditions
import org.opensearch.indexmanagement.indexstatemanagement.model.Transition
import org.opensearch.indexmanagement.indexstatemanagement.settings.ManagedIndexSettings
import org.opensearch.indexmanagement.indexstatemanagement.step.transition.AttemptTransitionStep
import org.opensearch.indexmanagement.indexstatemanagement.util.DEFAULT_INDEX_TYPE
import org.opensearch.indexmanagement.spi.indexstatemanagement.Step
import org.opensearch.indexmanagement.spi.indexstatemanagement.metrics.IndexManagementActionsMetrics
import org.opensearch.indexmanagement.spi.indexstatemanagement.metrics.actionmetrics.TransitionActionMetrics
import org.opensearch.indexmanagement.spi.indexstatemanagement.model.ActionMetaData
import org.opensearch.indexmanagement.spi.indexstatemanagement.model.ManagedIndexMetaData
import org.opensearch.indexmanagement.spi.indexstatemanagement.model.StepContext
import org.opensearch.indexmanagement.spi.indexstatemanagement.model.StepMetaData
import org.opensearch.jobscheduler.spi.utils.LockService
import org.opensearch.script.ScriptService
import org.opensearch.telemetry.metrics.Counter
import org.opensearch.telemetry.metrics.MetricsRegistry
import org.opensearch.telemetry.metrics.tags.Tags
import org.opensearch.test.OpenSearchTestCase
import org.opensearch.transport.RemoteTransportException
import org.opensearch.transport.client.AdminClient
import org.opensearch.transport.client.Client
import org.opensearch.transport.client.IndicesAdminClient
import java.time.Instant

class AttemptTransitionStepTests : OpenSearchTestCase() {
    private val indexName: String = "test"
    private val indexUUID: String = "indexUuid"
    private lateinit var metricsRegistry: MetricsRegistry
    private lateinit var transitionActionMetrics: TransitionActionMetrics

    @Suppress("UNCHECKED_CAST")
    private val indexMetadata: IndexMetadata =
        mock {
            on { rolloverInfos } doReturn mapOf<String, RolloverInfo>()
            on { indexUUID } doReturn indexUUID
        }
    private val metadata: Metadata =
        mock {
            on { index(any<String>()) } doReturn indexMetadata
            on { hasIndex(indexName) } doReturn true
        }
    private val clusterState: ClusterState = mock { on { metadata() } doReturn metadata }
    private val clusterService: ClusterService = mock { on { state() } doReturn clusterState }
    private val scriptService: ScriptService = mock()
    private val settings: Settings = Settings.EMPTY
    private val lockService: LockService = mock()

    private val docsStats: DocsStats = mock()
    private val primaries: CommonStats = mock { on { getDocs() } doReturn docsStats }
    private val statsResponse: IndicesStatsResponse = mock { on { primaries } doReturn primaries }

    @Before
    fun `setup settings`() {
        metricsRegistry = mock()
        whenever(metricsRegistry.createCounter(anyString(), anyString(), anyString())).thenAnswer {
            mock<Counter>()
        }
        IndexManagementActionsMetrics.instance.initialize(metricsRegistry)
        ManagedIndexRunner.registerIndexManagementActionMetrics(IndexManagementActionsMetrics.instance)
        transitionActionMetrics = IndexManagementActionsMetrics.instance.getActionMetrics(IndexManagementActionsMetrics.TRANSITION) as TransitionActionMetrics
        whenever(clusterService.clusterSettings).doReturn(ClusterSettings(Settings.EMPTY, setOf(ManagedIndexSettings.RESTRICTED_INDEX_PATTERN)))
    }

    fun `test stats response not OK`() {
        whenever(indexMetadata.creationDate).doReturn(5L)
        whenever(statsResponse.status).doReturn(RestStatus.INTERNAL_SERVER_ERROR)
        whenever(statsResponse.shardFailures).doReturn(IndicesStatsResponse.EMPTY)
        whenever(docsStats.count).doReturn(6L)
        whenever(docsStats.totalSizeInBytes).doReturn(2)
        val client = getClient(getAdminClient(getIndicesAdminClient(statsResponse, null)))
        val indexMetadataProvider = IndexMetadataProvider(settings, client, clusterService, mutableMapOf(DEFAULT_INDEX_TYPE to DefaultIndexMetadataService()))

        runBlocking {
            val managedIndexMetadata = ManagedIndexMetaData(indexName, indexUUID, "policy_id", null, null, null, null, null, null, null, ActionMetaData("transition", Instant.now().toEpochMilli(), 0, false, 1, null, null), null, null, null)
            val transitionsAction = TransitionsAction(listOf(Transition("some_state", Conditions(docCount = 5L))), indexMetadataProvider)
            val attemptTransitionStep = AttemptTransitionStep(transitionsAction)
            val context = StepContext(managedIndexMetadata, clusterService, client, null, null, scriptService, settings, lockService)
            attemptTransitionStep.preExecute(logger, context).execute().postExecute(logger, IndexManagementActionsMetrics.instance, attemptTransitionStep, managedIndexMetadata)
            val updatedManagedIndexMetaData = attemptTransitionStep.getUpdatedManagedIndexMetadata(managedIndexMetadata)
            assertEquals("Step status is not FAILED", Step.StepStatus.FAILED, updatedManagedIndexMetaData.stepMetaData?.stepStatus)
            assertEquals("Did not get correct failed message", AttemptTransitionStep.getFailedStatsMessage(indexName), updatedManagedIndexMetaData.info!!["message"])
            verify(transitionActionMetrics.failures).add(eq(1.0), any<Tags>())
        }
    }

    fun `test transitions fails on exception`() {
        whenever(indexMetadata.creationDate).doReturn(5L)
        val exception = IllegalArgumentException("example")
        val client = getClient(getAdminClient(getIndicesAdminClient(null, exception)))
        val indexMetadataProvider = IndexMetadataProvider(settings, client, clusterService, mutableMapOf(DEFAULT_INDEX_TYPE to DefaultIndexMetadataService()))

        runBlocking {
            val managedIndexMetadata = ManagedIndexMetaData(indexName, indexUUID, "policy_id", null, null, null, null, null, null, null, ActionMetaData("transition", Instant.now().toEpochMilli(), 0, false, 1, null, null), null, null, null)
            val transitionsAction = TransitionsAction(listOf(Transition("some_state", Conditions(docCount = 5L))), indexMetadataProvider)
            val attemptTransitionStep = AttemptTransitionStep(transitionsAction)
            val context = StepContext(managedIndexMetadata, clusterService, client, null, null, scriptService, settings, lockService)
            attemptTransitionStep.preExecute(logger, context).execute().postExecute(logger, IndexManagementActionsMetrics.instance, attemptTransitionStep, managedIndexMetadata)
            val updatedManagedIndexMetaData = attemptTransitionStep.getUpdatedManagedIndexMetadata(managedIndexMetadata)
            assertEquals("Step status is not FAILED", Step.StepStatus.FAILED, updatedManagedIndexMetaData.stepMetaData?.stepStatus)
            assertEquals("Did not get cause from nested exception", "example", updatedManagedIndexMetaData.info!!["cause"])
            verify(transitionActionMetrics.failures).add(eq(1.0), any<Tags>())
        }
    }

    fun `test transitions remote transport exception`() {
        whenever(indexMetadata.creationDate).doReturn(5L)
        val exception = RemoteTransportException("rte", IllegalArgumentException("nested"))
        val client = getClient(getAdminClient(getIndicesAdminClient(null, exception)))
        val indexMetadataProvider = IndexMetadataProvider(settings, client, clusterService, mutableMapOf(DEFAULT_INDEX_TYPE to DefaultIndexMetadataService()))

        runBlocking {
            val managedIndexMetadata = ManagedIndexMetaData(indexName, indexUUID, "policy_id", null, null, null, null, null, null, null, ActionMetaData("transition", Instant.now().toEpochMilli(), 0, false, 1, null, null), null, null, null)
            val transitionsAction = TransitionsAction(listOf(Transition("some_state", Conditions(docCount = 5L))), indexMetadataProvider)
            val attemptTransitionStep = AttemptTransitionStep(transitionsAction)
            val context = StepContext(managedIndexMetadata, clusterService, client, null, null, scriptService, settings, lockService)
            attemptTransitionStep.preExecute(logger, context).execute().postExecute(logger, IndexManagementActionsMetrics.instance, attemptTransitionStep, managedIndexMetadata)
            val updatedManagedIndexMetaData = attemptTransitionStep.getUpdatedManagedIndexMetadata(managedIndexMetadata)
            assertEquals("Step status is not FAILED", Step.StepStatus.FAILED, updatedManagedIndexMetaData.stepMetaData?.stepStatus)
            assertEquals("Did not get cause from nested exception", "nested", updatedManagedIndexMetaData.info!!["cause"])
            verify(transitionActionMetrics.failures).add(eq(1.0), any<Tags>())
        }
    }

    fun `test step start time resetting between two transitions`() {
        val indexMetadataProvider = IndexMetadataProvider(settings, mock(), clusterService, mutableMapOf())
        runBlocking {
            val completedStartTime = Instant.now()
            val managedIndexMetadata = ManagedIndexMetaData(indexName, indexUUID, "policy_id", null, null, null, null, null, null, null, ActionMetaData("transition", Instant.now().toEpochMilli(), 0, false, 1, null, null), StepMetaData("attempt_transition", completedStartTime.toEpochMilli(), Step.StepStatus.COMPLETED), null, null)
            val transitionsAction = TransitionsAction(listOf(Transition("some_state", null)), indexMetadataProvider)
            val attemptTransitionStep = AttemptTransitionStep(transitionsAction)
            Thread.sleep(50) // Make sure we give enough time for the instants to be different
            val startTime = attemptTransitionStep.getStepStartTime(managedIndexMetadata)
            assertNotEquals("Two separate transitions should not have same start time", completedStartTime.toEpochMilli(), startTime.toEpochMilli())
        }
    }

    fun `test min_rollover_age transition evaluates for reattached index tracked by plugin-injected uuid`() {
        // An extension can register a custom index UUID setting. For such an index getIndexUUID()
        // returns the stable plugin-injected UUID, which is what ISM keys the managed-index job on.
        // When the index leaves the cluster and re-attaches, cluster metadata assigns it a fresh raw
        // indexUUID while the plugin-injected UUID stays the same. The index HAS rolled over, so
        // rolloverInfos is present in cluster state. Before the fix, inCluster compared the raw live
        // UUID against the job UUID, treated the index as out-of-cluster, skipped getOldestRolloverTime(),
        // and failed the min_rollover_age transition with "...the index has never been rolled over".
        // With the fix, inCluster resolves identity via DefaultIndexMetadataService.getIndexUUID()
        // (as the coordinator and runner already do), so the rollover date is read and the transition
        // evaluates normally.
        val pluginUuidSetting = "index.plugin_injected_uuid"
        val liveClusterUuid = "liveClusterUuid"
        val pluginInjectedUuid = "pluginInjectedUuid"
        whenever(indexMetadata.indexUUID).doReturn(liveClusterUuid)
        whenever(indexMetadata.creationDate).doReturn(5L)
        whenever(indexMetadata.rolloverInfos).doReturn(mapOf("alias" to RolloverInfo("alias", emptyList(), 1L)))
        whenever(indexMetadata.settings).doReturn(Settings.builder().put(pluginUuidSetting, pluginInjectedUuid).build())
        val client = getClient(getAdminClient(getIndicesAdminClient(statsResponse, null)))
        val indexMetadataProvider =
            IndexMetadataProvider(
                settings, client, clusterService,
                mutableMapOf(DEFAULT_INDEX_TYPE to DefaultIndexMetadataService(pluginUuidSetting)),
            )

        runBlocking {
            // ISM keyed the job on the plugin-injected UUID, not the live cluster UUID.
            val managedIndexMetadata =
                ManagedIndexMetaData(
                    indexName, pluginInjectedUuid, "policy_id", null, null, null, null, null, null, null,
                    ActionMetaData("transition", Instant.now().toEpochMilli(), 0, false, 1, null, null), null, null, null,
                )
            val transitionsAction =
                TransitionsAction(listOf(Transition("some_state", Conditions(rolloverAge = TimeValue.timeValueDays(15)))), indexMetadataProvider)
            val attemptTransitionStep = AttemptTransitionStep(transitionsAction)
            val context = StepContext(managedIndexMetadata, clusterService, client, null, null, scriptService, settings, lockService)
            attemptTransitionStep.preExecute(logger, context).execute().postExecute(logger, IndexManagementActionsMetrics.instance, attemptTransitionStep, managedIndexMetadata)
            val updatedManagedIndexMetaData = attemptTransitionStep.getUpdatedManagedIndexMetadata(managedIndexMetadata)
            assertEquals(
                "min_rollover_age transition should evaluate for a rolled-over index tracked by a plugin-injected UUID," +
                    " not fail with 'never been rolled over'",
                Step.StepStatus.COMPLETED,
                updatedManagedIndexMetaData.stepMetaData?.stepStatus,
            )
            assertEquals("Should transition to the target state", "some_state", updatedManagedIndexMetaData.transitionTo)
        }
    }

    fun `test min_rollover_age transition fails when index is not present in cluster state`() {
        // Covers the out-of-cluster branch of the identity resolution: the index is absent from
        // cluster state, so metadata.index() returns null and hasIndex is false. This exercises the
        // null branch of indexMetadata?.let { getIndexUUID(it) } and the short-circuit branch of
        // hasIndex(indexName) && clusterStateUuid == ..., complementing the in-cluster test above.
        // inCluster is false, the rollover date cannot be read, and the min_rollover_age transition
        // fails.
        whenever(metadata.index(any<String>())).thenReturn(null)
        whenever(metadata.hasIndex(indexName)).thenReturn(false)
        val client = getClient(getAdminClient(getIndicesAdminClient(statsResponse, null)))
        val indexMetadataProvider =
            IndexMetadataProvider(
                settings, client, clusterService,
                mutableMapOf(DEFAULT_INDEX_TYPE to DefaultIndexMetadataService()),
            )

        runBlocking {
            val managedIndexMetadata =
                ManagedIndexMetaData(
                    indexName, indexUUID, "policy_id", null, null, null, null, null, null, null,
                    ActionMetaData("transition", Instant.now().toEpochMilli(), 0, false, 1, null, null), null, null, null,
                )
            val transitionsAction =
                TransitionsAction(listOf(Transition("some_state", Conditions(rolloverAge = TimeValue.timeValueDays(15)))), indexMetadataProvider)
            val attemptTransitionStep = AttemptTransitionStep(transitionsAction)
            val context = StepContext(managedIndexMetadata, clusterService, client, null, null, scriptService, settings, lockService)
            attemptTransitionStep.preExecute(logger, context).execute().postExecute(logger, IndexManagementActionsMetrics.instance, attemptTransitionStep, managedIndexMetadata)
            val updatedManagedIndexMetaData = attemptTransitionStep.getUpdatedManagedIndexMetadata(managedIndexMetadata)
            assertEquals("Step status is not FAILED", Step.StepStatus.FAILED, updatedManagedIndexMetaData.stepMetaData?.stepStatus)
            assertEquals(
                "Did not get rollover date failure message",
                AttemptTransitionStep.getFailedRolloverDateMessage(indexName),
                updatedManagedIndexMetaData.info!!["message"],
            )
        }
    }

    fun `test min_rollover_age transition fails when resolved uuid does not match the managed job uuid`() {
        // Covers the branch where the index IS in cluster state (hasIndex true) but its resolved
        // UUID differs from the UUID the managed-index job is keyed on, so inCluster is false. This
        // exercises the false outcome of the clusterStateUuid == context.metadata.indexUuid comparison.
        whenever(indexMetadata.indexUUID).doReturn("liveClusterUuid")
        whenever(indexMetadata.creationDate).doReturn(5L)
        val client = getClient(getAdminClient(getIndicesAdminClient(statsResponse, null)))
        val indexMetadataProvider =
            IndexMetadataProvider(
                settings, client, clusterService,
                mutableMapOf(DEFAULT_INDEX_TYPE to DefaultIndexMetadataService()),
            )

        runBlocking {
            // Job keyed on a different UUID than the live cluster UUID (no custom setting registered).
            val managedIndexMetadata =
                ManagedIndexMetaData(
                    indexName, "differentJobUuid", "policy_id", null, null, null, null, null, null, null,
                    ActionMetaData("transition", Instant.now().toEpochMilli(), 0, false, 1, null, null), null, null, null,
                )
            val transitionsAction =
                TransitionsAction(listOf(Transition("some_state", Conditions(rolloverAge = TimeValue.timeValueDays(15)))), indexMetadataProvider)
            val attemptTransitionStep = AttemptTransitionStep(transitionsAction)
            val context = StepContext(managedIndexMetadata, clusterService, client, null, null, scriptService, settings, lockService)
            attemptTransitionStep.preExecute(logger, context).execute().postExecute(logger, IndexManagementActionsMetrics.instance, attemptTransitionStep, managedIndexMetadata)
            val updatedManagedIndexMetaData = attemptTransitionStep.getUpdatedManagedIndexMetadata(managedIndexMetadata)
            assertEquals("Step status is not FAILED", Step.StepStatus.FAILED, updatedManagedIndexMetaData.stepMetaData?.stepStatus)
            assertEquals(
                "Did not get rollover date failure message",
                AttemptTransitionStep.getFailedRolloverDateMessage(indexName),
                updatedManagedIndexMetaData.info!!["message"],
            )
        }
    }

    // A step run with the stats of the index failing, so a step that looks at a doc count condition does not get through
    private fun runTransitionStep(transitions: List<Transition>, skipConditions: Boolean): ManagedIndexMetaData {
        whenever(indexMetadata.creationDate).doReturn(Instant.now().toEpochMilli())
        whenever(statsResponse.status).doReturn(RestStatus.INTERNAL_SERVER_ERROR)
        whenever(statsResponse.shardFailures).doReturn(IndicesStatsResponse.EMPTY)
        val client = getClient(getAdminClient(getIndicesAdminClient(statsResponse, null)))
        val indexMetadataProvider = IndexMetadataProvider(settings, client, clusterService, mutableMapOf(DEFAULT_INDEX_TYPE to DefaultIndexMetadataService()))
        val managedIndexMetadata = ManagedIndexMetaData(
            indexName, indexUUID, "policy_id", null, null, null, null, null, null, null,
            ActionMetaData("transition", Instant.now().toEpochMilli(), 0, false, 1, null, null), null, null, null,
        )
        val step = AttemptTransitionStep(TransitionsAction(transitions, indexMetadataProvider, skipConditions))
        runBlocking {
            step.preExecute(logger, StepContext(managedIndexMetadata, clusterService, client, null, null, scriptService, settings, lockService)).execute()
        }
        return step.getUpdatedManagedIndexMetadata(managedIndexMetadata)
    }

    fun `test conditions are evaluated by default`() {
        val updated = runTransitionStep(listOf(Transition("some_state", Conditions(indexAge = TimeValue.timeValueDays(30)))), skipConditions = false)

        assertEquals(Step.StepStatus.CONDITION_NOT_MET, updated.stepMetaData?.stepStatus)
        assertNull(updated.transitionTo)
    }

    fun `test skipping the conditions takes the transition although its condition is not met`() {
        val updated = runTransitionStep(listOf(Transition("some_state", Conditions(indexAge = TimeValue.timeValueDays(30)))), skipConditions = true)

        assertEquals(Step.StepStatus.COMPLETED, updated.stepMetaData?.stepStatus)
        assertEquals("some_state", updated.transitionTo)
        assertEquals(AttemptTransitionStep.getSuccessMessage(indexName, "some_state"), updated.info!!["message"])
    }

    fun `test skipping the conditions takes the first transition`() {
        val transitions = listOf(
            Transition("first_state", Conditions(indexAge = TimeValue.timeValueDays(30))),
            Transition("second_state", null),
        )

        assertEquals("second_state", runTransitionStep(transitions, skipConditions = false).transitionTo)
        assertEquals("first_state", runTransitionStep(transitions, skipConditions = true).transitionTo)
    }

    fun `test skipping the conditions does not need what they are evaluated with`() {
        // neither the stats of the index (they fail here) nor a rollover date (the index never rolled over) are needed
        val withDocCount = runTransitionStep(listOf(Transition("some_state", Conditions(docCount = 5L))), skipConditions = true)
        val withRolloverAge = runTransitionStep(listOf(Transition("some_state", Conditions(rolloverAge = TimeValue.timeValueDays(15)))), skipConditions = true)

        assertEquals(Step.StepStatus.COMPLETED, withDocCount.stepMetaData?.stepStatus)
        assertEquals("some_state", withDocCount.transitionTo)
        assertEquals(Step.StepStatus.COMPLETED, withRolloverAge.stepMetaData?.stepStatus)
        assertEquals("some_state", withRolloverAge.transitionTo)
    }

    fun `test skipping the conditions of a state without transitions still completes the policy`() {
        val updated = runTransitionStep(emptyList(), skipConditions = true)

        assertTrue(updated.policyCompleted == true)
        assertNull(updated.transitionTo)
    }

    private fun getClient(adminClient: AdminClient): Client = mock { on { admin() } doReturn adminClient }

    private fun getAdminClient(indicesAdminClient: IndicesAdminClient): AdminClient = mock { on { indices() } doReturn indicesAdminClient }

    private fun getIndicesAdminClient(statsResponse: IndicesStatsResponse?, exception: Exception?): IndicesAdminClient {
        assertTrue("Must provide one and only one response or exception", (statsResponse != null).xor(exception != null))
        return mock {
            doAnswer { invocationOnMock ->
                val listener = invocationOnMock.getArgument<ActionListener<IndicesStatsResponse>>(1)
                if (statsResponse != null) {
                    listener.onResponse(statsResponse)
                } else {
                    listener.onFailure(exception)
                }
            }.whenever(this.mock).stats(any(), any())
        }
    }
}
