/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.indexmanagement.indexstatemanagement.runner

import org.apache.hc.core5.http.ContentType
import org.apache.hc.core5.http.io.entity.StringEntity
import org.opensearch.client.Request
import org.opensearch.common.settings.Settings
import org.opensearch.core.rest.RestStatus
import org.opensearch.indexmanagement.IndexManagementPlugin.Companion.INDEX_MANAGEMENT_INDEX
import org.opensearch.indexmanagement.indexstatemanagement.ISMActionsParser
import org.opensearch.indexmanagement.indexstatemanagement.IndexStateManagementRestTestCase
import org.opensearch.indexmanagement.indexstatemanagement.action.OpenAction
import org.opensearch.indexmanagement.indexstatemanagement.action.ReadOnlyAction
import org.opensearch.indexmanagement.indexstatemanagement.model.ChangePolicy
import org.opensearch.indexmanagement.indexstatemanagement.model.Conditions
import org.opensearch.indexmanagement.indexstatemanagement.model.ManagedIndexConfig
import org.opensearch.indexmanagement.indexstatemanagement.model.Policy
import org.opensearch.indexmanagement.indexstatemanagement.model.State
import org.opensearch.indexmanagement.indexstatemanagement.randomDeleteActionConfig
import org.opensearch.indexmanagement.indexstatemanagement.randomErrorNotification
import org.opensearch.indexmanagement.indexstatemanagement.randomPolicy
import org.opensearch.indexmanagement.indexstatemanagement.randomReadOnlyActionConfig
import org.opensearch.indexmanagement.indexstatemanagement.randomReadWriteActionConfig
import org.opensearch.indexmanagement.indexstatemanagement.randomState
import org.opensearch.indexmanagement.indexstatemanagement.randomTransition
import org.opensearch.indexmanagement.indexstatemanagement.resthandler.RestChangePolicyAction
import org.opensearch.indexmanagement.indexstatemanagement.settings.ManagedIndexSettings
import org.opensearch.indexmanagement.indexstatemanagement.step.readonly.SetReadOnlyStep
import org.opensearch.indexmanagement.indexstatemanagement.step.readwrite.SetReadWriteStep
import org.opensearch.indexmanagement.indexstatemanagement.step.transition.AttemptTransitionStep
import org.opensearch.indexmanagement.indexstatemanagement.util.managedIndexMetadataID
import org.opensearch.indexmanagement.makeRequest
import org.opensearch.indexmanagement.spi.indexstatemanagement.model.ManagedIndexMetaData
import org.opensearch.indexmanagement.spi.indexstatemanagement.model.PolicyRetryInfoMetaData
import org.opensearch.indexmanagement.waitFor
import org.opensearch.jobscheduler.spi.LockModel
import org.opensearch.jobscheduler.spi.schedule.IntervalSchedule
import java.time.Instant
import java.time.temporal.ChronoUnit

class ManagedIndexRunnerIT : IndexStateManagementRestTestCase() {
    fun `test job document policy version change that is not an interrupted policy change fails the job`() {
        val indexName = "version_conflict_index"
        val policyID = "version_conflict_policy"
        val policy = createPolicy(openStatePolicy(policyID, indexName), policyID)
        createIndex(indexName, policyID)
        val managedIndexConfig = getExistingManagedIndexConfig(indexName)

        // init policy on managed index
        updateManagedIndexConfigStartTime(managedIndexConfig)
        waitFor { assertEquals(policy.id, getExplainManagedIndexMetaData(indexName).policyID) }

        // the job document now pins a policy version the metadata was not written under, and no policy change explains it
        updateManagedIndexConfigPolicySeqNo(managedIndexConfig.copy(policySeqNo = 17))
        updateManagedIndexConfigStartTime(managedIndexConfig)

        // reconciliation does not repair such metadata: the managed index is failed and the job disabled as before
        waitForVersionConflictFailure(indexName)
    }

    fun `test job document policy version change fails the job when reconciliation is disabled`() {
        updateClusterSetting(ManagedIndexSettings.POLICY_VERSION_RECONCILIATION_ENABLED.key, "false", escapeValue = false)
        try {
            val indexName = "version_conflict_disabled_index"
            val policyID = "version_conflict_disabled_policy"
            val policy = createPolicy(openStatePolicy(policyID, indexName), policyID)
            createIndex(indexName, policyID)
            val managedIndexConfig = getExistingManagedIndexConfig(indexName)

            // init policy on managed index
            updateManagedIndexConfigStartTime(managedIndexConfig)
            waitFor { assertEquals(policy.id, getExplainManagedIndexMetaData(indexName).policyID) }

            // change policy seqNo on managed index
            updateManagedIndexConfigPolicySeqNo(managedIndexConfig.copy(policySeqNo = 17))

            // start execution to see if it moves to failed because of version conflict
            updateManagedIndexConfigStartTime(managedIndexConfig)

            waitForVersionConflictFailure(indexName)
        } finally {
            updateClusterSetting(ManagedIndexSettings.POLICY_VERSION_RECONCILIATION_ENABLED.key, "true", escapeValue = false)
        }
    }

    fun `test interrupted policy change is completed instead of failing the job`() {
        val indexName = "interrupted_change_index"
        val policyA = createPolicy(openStatePolicy("interrupted_change_a", indexName), "interrupted_change_a")
        val policyB = createPolicy(openStatePolicy("interrupted_change_b", indexName), "interrupted_change_b")
        createIndex(indexName, policyA.id)
        val managedIndexConfig = getExistingManagedIndexConfig(indexName)

        // init policy on managed index
        updateManagedIndexConfigStartTime(managedIndexConfig)
        waitFor { assertEquals(policyA.id, getExplainManagedIndexMetaData(indexName).policyID) }

        // Stage a policy change that was interrupted after its first write: the change is pending on the job document
        // while the metadata already carries the new policy's version
        val changePolicy = ChangePolicy(policyB.id, null, emptyList(), false)
        val response =
            client().makeRequest(
                "POST", "${RestChangePolicyAction.CHANGE_POLICY_BASE_URI}/$indexName", emptyMap(), changePolicy.toHttpEntity(),
            )
        assertEquals("Unexpected RestStatus", RestStatus.OK, response.restStatus())
        waitFor { assertEquals(policyB.id, getExistingManagedIndexConfig(indexName).changePolicy?.policyID) }
        updateManagedIndexMetaDataPolicyVersion(managedIndexConfig.indexUuid, policyB)

        // the next run completes the change instead of failing the job
        updateManagedIndexConfigStartTime(managedIndexConfig)
        waitFor {
            val config = getExistingManagedIndexConfig(indexName)
            assertEquals("job document was not moved to the new policy", policyB.id, config.policyID)
            assertNull("pending change was not cleared", config.changePolicy)
            assertTrue("job must stay enabled", config.enabled)
            val metadata = getExplainManagedIndexMetaData(indexName)
            assertEquals(policyB.id, metadata.policyID)
            assertEquals(policyB.seqNo, metadata.policySeqNo)
            assertEquals(policyB.primaryTerm, metadata.policyPrimaryTerm)
            assertEquals("managed index must not be failed", false, metadata.policyRetryInfo?.failed)
        }
    }

    /** The pre-reconciliation outcome: the metadata is failed with the version conflict message and the job is disabled. */
    private fun waitForVersionConflictFailure(indexName: String) {
        val expectedInfoString = mapOf("message" to "There is a version conflict between your previous execution and your managed index").toString()
        waitFor {
            assertPredicatesOnMetaData(
                listOf(
                    indexName to
                        listOf(
                            PolicyRetryInfoMetaData.RETRY_INFO to

                                fun(retryInfoMetaDataMap: Any?): Boolean =
                                    assertRetryInfoEquals(PolicyRetryInfoMetaData(true, 0), retryInfoMetaDataMap),
                            ManagedIndexMetaData.INFO to

                                fun(info: Any?): Boolean = expectedInfoString == info.toString(),
                        ),
                ),
                getExplainMap(indexName),
                strict = false,
            )
        }
        waitFor { assertFalse("job must be disabled", getExistingManagedIndexConfig(indexName).enabled) }
    }

    /** A policy with a single state whose only action opens the index. */
    private fun openStatePolicy(policyID: String, indexName: String): Policy {
        val states = listOf(State("OpenState", listOf(OpenAction(0)), listOf()))
        return Policy(
            id = policyID,
            description = "$indexName description",
            schemaVersion = 1L,
            lastUpdatedTime = Instant.now().truncatedTo(ChronoUnit.MILLIS),
            errorNotification = randomErrorNotification(),
            defaultState = states[0].name,
            states = states,
        )
    }

    /** Stamps the metadata document with the given policy's id and version, as the first write of a policy change does. */
    private fun updateManagedIndexMetaDataPolicyVersion(indexUuid: String, policy: Policy) {
        val body =
            """
            {"doc":{"${ManagedIndexMetaData.MANAGED_INDEX_METADATA_TYPE}":{
                "${ManagedIndexMetaData.POLICY_ID}":"${policy.id}",
                "${ManagedIndexMetaData.POLICY_SEQ_NO}":${policy.seqNo},
                "${ManagedIndexMetaData.POLICY_PRIMARY_TERM}":${policy.primaryTerm}}}}
            """.trimIndent()
        val response =
            adminClient().makeRequest(
                "POST", "$INDEX_MANAGEMENT_INDEX/_update/${managedIndexMetadataID(indexUuid)}?routing=$indexUuid&refresh=true",
                StringEntity(body, ContentType.APPLICATION_JSON),
            )
        assertEquals("Request failed", RestStatus.OK, response.restStatus())
    }

    fun `test job interval changing`() {
        val indexName = "job_interval_index_"

        val createdPolicy = createRandomPolicy()
        createIndex(indexName, createdPolicy.id)

        val managedIndexConfig = getExistingManagedIndexConfig(indexName)

        assertEquals(
            "Created managed index did not default to ${ManagedIndexSettings.DEFAULT_JOB_INTERVAL} minutes",
            ManagedIndexSettings.DEFAULT_JOB_INTERVAL, (managedIndexConfig.jobSchedule as IntervalSchedule).interval,
        )

        // init policy
        updateManagedIndexConfigStartTime(managedIndexConfig)
        waitFor { assertEquals(createdPolicy.id, getManagedIndexConfigByDocId(managedIndexConfig.id)?.policyID) }
        // change cluster job interval setting to 2 (minutes)
        updateClusterSetting(ManagedIndexSettings.JOB_INTERVAL.key, "2")
        // fast forward to next execution where at the end we should change the job interval time
        updateManagedIndexConfigStartTime(managedIndexConfig)
        waitFor { (getManagedIndexConfigByDocId(managedIndexConfig.id)?.jobSchedule as? IntervalSchedule)?.interval == 2 }
        waitFor {
            assertEquals(createdPolicy.id, getManagedIndexConfigByDocId(managedIndexConfig.id)?.policyID)
            val currInterval = (getManagedIndexConfigByDocId(managedIndexConfig.id)?.jobSchedule as? IntervalSchedule)?.interval
            assertEquals("Managed index was not created with default job interval", ManagedIndexSettings.DEFAULT_JOB_INTERVAL, currInterval)
        }

        // change cluster job interval setting to 2 (minutes)
        val newJobInterval = 2
        updateClusterSetting(ManagedIndexSettings.JOB_INTERVAL.key, newJobInterval.toString())

        // Create a new index and policy to check if they have the updated interval
        val newIndexName = indexName + "new"
        val newCreatedPolicy = createRandomPolicy()
        createIndex(newIndexName, newCreatedPolicy.id)

        val newManagedIndexConfig = getExistingManagedIndexConfig(newIndexName)

        assertEquals(
            "New managed index did not have updated job schedule interval",
            newJobInterval, (newManagedIndexConfig.jobSchedule as IntervalSchedule).interval,
        )

        // init new policy
        updateManagedIndexConfigStartTime(newManagedIndexConfig)
        waitFor {
            assertEquals(newCreatedPolicy.id, getManagedIndexConfigByDocId(newManagedIndexConfig.id)?.policyID)
            val currInterval = (getManagedIndexConfigByDocId(newManagedIndexConfig.id)?.jobSchedule as? IntervalSchedule)?.interval
            assertEquals("Failed to update ManagedIndexConfig interval", newJobInterval, currInterval)
        }
    }

    fun `test allow list fails execution`() {
        val indexName = "allow_list_index"

        val firstState =
            randomState(
                name = "first_state", actions = listOf(randomReadOnlyActionConfig()),
                transitions = listOf(randomTransition(stateName = "second_state", conditions = null)),
            )
        val secondState =
            randomState(
                name = "second_state", actions = listOf(randomReadWriteActionConfig()),
                transitions = listOf(randomTransition(stateName = "first_state", conditions = null)),
            )
        val randomPolicy = randomPolicy(id = "allow_policy", states = listOf(firstState, secondState))

        val createdPolicy = createPolicy(randomPolicy, "allow_policy")
        createIndex(indexName, createdPolicy.id)

        val managedIndexConfig = getExistingManagedIndexConfig(indexName)

        // init policy
        updateManagedIndexConfigStartTime(managedIndexConfig)
        waitFor { assertEquals(createdPolicy.id, getExplainManagedIndexMetaData(indexName).policyID) }

        // speed up to first execution that should set index to read only
        updateManagedIndexConfigStartTime(managedIndexConfig)
        waitFor { assertEquals(SetReadOnlyStep.getSuccessMessage(indexName), getExplainManagedIndexMetaData(indexName).info?.get("message")) }

        // speed up to second execution that should transition to second_state
        updateManagedIndexConfigStartTime(managedIndexConfig)
        waitFor { assertEquals(AttemptTransitionStep.getSuccessMessage(indexName, secondState.name), getExplainManagedIndexMetaData(indexName).info?.get("message")) }

        // speed up to third execution that should set index back to read write
        updateManagedIndexConfigStartTime(managedIndexConfig)
        waitFor { assertEquals(SetReadWriteStep.getSuccessMessage(indexName), getExplainManagedIndexMetaData(indexName).info?.get("message")) }

        // speed up to fourth execution that should transition to first_state
        updateManagedIndexConfigStartTime(managedIndexConfig)
        waitFor { assertEquals(AttemptTransitionStep.getSuccessMessage(indexName, firstState.name), getExplainManagedIndexMetaData(indexName).info?.get("message")) }

        // remove read_only from the allowlist
        val allowedActions =
            ISMActionsParser.instance.parsers.map { it.getActionType() }.toList()
                .filter { actionType -> actionType != ReadOnlyAction.name }
                .joinToString(prefix = "[", postfix = "]") { string -> "\"$string\"" }
        updateClusterSetting(ManagedIndexSettings.ALLOW_LIST.key, allowedActions, escapeValue = false)

        // speed up to fifth execution that should try to set index to read only and fail because the action is not allowed
        updateManagedIndexConfigStartTime(managedIndexConfig)
        waitFor { assertEquals("Attempted to execute action=read_only which is not allowed.", getExplainManagedIndexMetaData(indexName).info?.get("message")) }
    }

    fun `test jitter changing`() {
        val indexName = "jitter_index_"

        val createdPolicy = createRandomPolicy()
        createIndex(indexName, createdPolicy.id)

        val managedIndexConfig = getExistingManagedIndexConfig(indexName)
        assertEquals(
            "Created managed index did not default to 0.0", 0.0, managedIndexConfig.jitter,
        )

        waitFor {
            assertEquals(createdPolicy.id, getManagedIndexConfigByDocId(managedIndexConfig.id)?.policyID)
            val currJitter = getManagedIndexConfigByDocId(managedIndexConfig.id)?.jitter
            assertEquals("Managed index was not created with 0.0 jitter", 0.0, currJitter)
        }

        // change jitter to 0.5
        val newJitter = 0.5
        updateIndexStateManagementJitterSetting(newJitter)

        // Create a new index and policy to check if they have the updated jitter
        val newIndexName = indexName + "new"
        val newCreatedPolicy = createRandomPolicy()
        createIndex(newIndexName, newCreatedPolicy.id)

        val newManagedIndexConfig = getExistingManagedIndexConfig(newIndexName)
        assertEquals(
            "New managed index did not have updated jitter", newJitter, newManagedIndexConfig.jitter,
        )

        waitFor {
            assertEquals(newCreatedPolicy.id, getManagedIndexConfigByDocId(newManagedIndexConfig.id)?.policyID)
            val currJitter = getManagedIndexConfigByDocId(newManagedIndexConfig.id)?.jitter
            assertEquals("Failed to update ManagedIndexConfig jitter", newJitter, currJitter)
        }

        // init policy on the existing managed index, then fast forward to the next execution where at the end its jitter should change
        updateManagedIndexConfigStartTime(managedIndexConfig)
        waitFor { assertEquals(createdPolicy.id, getExplainManagedIndexMetaData(indexName).policyID) }
        updateManagedIndexConfigStartTime(managedIndexConfig)
        waitFor { assertEquals("Existing managed index did not get updated jitter", newJitter, getManagedIndexConfigByDocId(managedIndexConfig.id)?.jitter) }
    }

    fun `test job document without jitter gets the jitter setting`() {
        val indexName = "no_jitter_index"
        // a small jitter keeps the job's next runs within the test's wait
        val jitter = 0.01
        updateIndexStateManagementJitterSetting(jitter)
        // a transition that is never met keeps the policy from completing, which would also write the job document
        val waitingState = randomState(name = "waiting", transitions = listOf(randomTransition(stateName = "never", conditions = Conditions(docCount = Long.MAX_VALUE))))
        val policyID = "no_jitter_policy"
        val createdPolicy = createPolicy(randomPolicy(id = policyID, states = listOf(waitingState, randomState(name = "never"))), policyID)
        createIndex(indexName, createdPolicy.id)
        val managedIndexConfig = getExistingManagedIndexConfig(indexName)

        // job documents created before ISM set a jitter have none, which the job scheduler treats as no jitter
        val response =
            adminClient().makeRequest(
                "POST", "$INDEX_MANAGEMENT_INDEX/_update/${managedIndexConfig.id}",
                StringEntity("{\"doc\":{\"managed_index\":{\"jitter\":null}}}", ContentType.APPLICATION_JSON),
            )
        assertEquals("Request failed", RestStatus.OK, response.restStatus())
        assertNull(getManagedIndexConfigByDocId(managedIndexConfig.id)?.jitter)

        // init policy, then fast forward to the next execution where at the end the jitter setting should be applied
        updateManagedIndexConfigStartTime(managedIndexConfig)
        waitFor { assertEquals(createdPolicy.id, getExplainManagedIndexMetaData(indexName).policyID) }
        updateManagedIndexConfigStartTime(managedIndexConfig)
        val startTime = (getManagedIndexConfigByDocId(managedIndexConfig.id)?.jobSchedule as IntervalSchedule).startTime
        waitFor { assertEquals("Managed index did not get the jitter setting", jitter, getManagedIndexConfigByDocId(managedIndexConfig.id)?.jitter) }
        val updatedManagedIndexConfig = requireNotNull(getManagedIndexConfigByDocId(managedIndexConfig.id))
        assertEquals("Applying the jitter changed the job start time", startTime, (updatedManagedIndexConfig.jobSchedule as IntervalSchedule).startTime)

        // a run on a job that already has the jitter setting does not write the job document again
        val lockTimeBeforeRun = jobLockTime(updatedManagedIndexConfig)
        updateManagedIndexConfigStartTime(updatedManagedIndexConfig)
        val seqNoBeforeRun = getManagedIndexConfigByDocId(managedIndexConfig.id)?.seqNo
        waitFor {
            assertTrue("Job did not run again", jobLockTime(updatedManagedIndexConfig) > lockTimeBeforeRun)
            assertTrue("Job run did not finish", jobLockReleased(updatedManagedIndexConfig))
        }
        assertEquals("Job document was written again", seqNoBeforeRun, getManagedIndexConfigByDocId(managedIndexConfig.id)?.seqNo)
    }

    @Suppress("UNCHECKED_CAST")
    private fun jobLock(job: ManagedIndexConfig): Map<String, Any> =
        adminClient().makeRequest("GET", ".opendistro-job-scheduler-lock/_doc/${LockModel.generateLockId(INDEX_MANAGEMENT_INDEX, job.id)}")
            .asMap()["_source"] as Map<String, Any>

    private fun jobLockTime(job: ManagedIndexConfig): Long = (jobLock(job)[LockModel.LOCK_TIME] as Number).toLong()

    private fun jobLockReleased(job: ManagedIndexConfig): Boolean = jobLock(job)[LockModel.RELEASED] == true

    @Suppress("UNCHECKED_CAST")
    fun `test allow running on red cluster setting can be toggled dynamically`() {
        // A successful update also verifies the setting is registered by the plugin, otherwise the
        // persistent cluster settings update would be rejected as an unknown setting.
        updateClusterSetting(ManagedIndexSettings.ALLOW_RUNNING_ON_RED_CLUSTER.key, "true", escapeValue = false)

        val response = client().makeRequest("GET", "_cluster/settings", mapOf("flat_settings" to "true"))
        val persistentSettings = response.asMap()["persistent"] as Map<String, Any?>
        assertEquals(
            "Cluster setting was not applied",
            "true",
            persistentSettings[ManagedIndexSettings.ALLOW_RUNNING_ON_RED_CLUSTER.key],
        )

        // reset to default so it doesn't leak into other tests
        updateClusterSetting(ManagedIndexSettings.ALLOW_RUNNING_ON_RED_CLUSTER.key, "false", escapeValue = false)
    }

    @Suppress("UNCHECKED_CAST")
    fun `test job document check setting can be toggled dynamically`() {
        // A successful update also verifies the setting is registered by the plugin, otherwise the
        // persistent cluster settings update would be rejected as an unknown setting.
        updateClusterSetting(ManagedIndexSettings.JOB_DOCUMENT_CHECK_ENABLED.key, "false", escapeValue = false)

        val response = client().makeRequest("GET", "_cluster/settings", mapOf("flat_settings" to "true"))
        val persistentSettings = response.asMap()["persistent"] as Map<String, Any?>
        assertEquals(
            "Cluster setting was not applied",
            "false",
            persistentSettings[ManagedIndexSettings.JOB_DOCUMENT_CHECK_ENABLED.key],
        )

        // reset to default so it doesn't leak into other tests
        updateClusterSetting(ManagedIndexSettings.JOB_DOCUMENT_CHECK_ENABLED.key, "true", escapeValue = false)
    }

    fun `test delete action runs on red cluster only after setting is enabled`() {
        val indexName = "red_cluster_delete_index"
        val policyID = "red_cluster_delete_policy"
        val redHealthTriggerIndex = "red_cluster_delete_trigger"
        val deleteState = randomState(name = "delete_state", actions = listOf(randomDeleteActionConfig()))
        val policy = createPolicy(randomPolicy(id = policyID, states = listOf(deleteState)), policyID)

        createIndex(indexName, policy.id, replicas = "0")
        val managedIndexConfig = getExistingManagedIndexConfig(indexName)
        updateManagedIndexConfigStartTime(managedIndexConfig)
        waitFor { assertEquals(policy.id, getExplainManagedIndexMetaData(indexName).policyID) }
        val metadataBeforeRedClusterRun = getExplainManagedIndexMetaData(indexName)

        try {
            updateClusterSetting(ManagedIndexSettings.ALLOW_RUNNING_ON_RED_CLUSTER.key, "false", escapeValue = false)
            createRedHealthTrigger(redHealthTriggerIndex)
            updateManagedIndexConfigStartTime(managedIndexConfig)
            Thread.sleep(RED_CLUSTER_SKIP_ASSERTION_DELAY_MILLIS)

            assertIndexExists(indexName)
            val metadataAfterRedClusterRun = getExplainManagedIndexMetaData(indexName)
            assertEquals(metadataBeforeRedClusterRun.actionMetaData, metadataAfterRedClusterRun.actionMetaData)
            assertEquals(metadataBeforeRedClusterRun.stepMetaData, metadataAfterRedClusterRun.stepMetaData)

            updateClusterSetting(ManagedIndexSettings.ALLOW_RUNNING_ON_RED_CLUSTER.key, "true", escapeValue = false)
            updateManagedIndexConfigStartTime(managedIndexConfig)

            waitFor { assertIndexDoesNotExist(indexName) }
            assertEquals("red", getClusterHealthStatus())
        } finally {
            cleanupRedClusterTest(redHealthTriggerIndex)
        }
    }

    fun `test read write action waits for red cluster to recover`() {
        val indexName = "red_cluster_read_write_index"
        val policyID = "red_cluster_read_write_policy"
        val redHealthTriggerIndex = "red_cluster_read_write_trigger"
        val readWriteState = randomState(name = "read_write_state", actions = listOf(randomReadWriteActionConfig()))
        val policy = createPolicy(randomPolicy(id = policyID, states = listOf(readWriteState)), policyID)

        createIndex(indexName, null, replicas = "0")
        updateIndexSettings(indexName, Settings.builder().put("index.blocks.write", true))
        assertEquals("true", getIndexBlocksWriteSetting(indexName))
        addPolicyToIndex(indexName, policy.id)

        val managedIndexConfig = getExistingManagedIndexConfig(indexName)
        updateManagedIndexConfigStartTime(managedIndexConfig)
        waitFor { assertEquals(policy.id, getExplainManagedIndexMetaData(indexName).policyID) }
        val metadataBeforeRedClusterRun = getExplainManagedIndexMetaData(indexName)

        try {
            updateClusterSetting(ManagedIndexSettings.ALLOW_RUNNING_ON_RED_CLUSTER.key, "true", escapeValue = false)
            createRedHealthTrigger(redHealthTriggerIndex)
            updateManagedIndexConfigStartTime(managedIndexConfig)
            Thread.sleep(RED_CLUSTER_SKIP_ASSERTION_DELAY_MILLIS)

            assertEquals("true", getIndexBlocksWriteSetting(indexName))
            val metadataAfterRedClusterRun = getExplainManagedIndexMetaData(indexName)
            assertEquals(metadataBeforeRedClusterRun.actionMetaData, metadataAfterRedClusterRun.actionMetaData)
            assertEquals(metadataBeforeRedClusterRun.stepMetaData, metadataAfterRedClusterRun.stepMetaData)

            deleteRedHealthTrigger(redHealthTriggerIndex)
            updateManagedIndexConfigStartTime(managedIndexConfig)

            waitFor { assertEquals("false", getIndexBlocksWriteSetting(indexName)) }
        } finally {
            cleanupRedClusterTest(redHealthTriggerIndex)
        }
    }

    private fun createRedHealthTrigger(indexName: String) {
        val request = Request("PUT", "/$indexName?wait_for_active_shards=0")
        request.setJsonEntity(
            """
            {
              "settings": {
                "index.number_of_shards": 1,
                "index.number_of_replicas": 0,
                "index.routing.allocation.require._name": "$NONEXISTENT_NODE_NAME"
              }
            }
            """.trimIndent(),
        )
        val response = client().performRequest(request)
        assertEquals("Failed to create red-health trigger index", RestStatus.OK, response.restStatus())
        waitFor { assertEquals("red", getClusterHealthStatus()) }
    }

    private fun deleteRedHealthTrigger(indexName: String) {
        if (isIndexExists(indexName)) {
            deleteIndex(indexName)
        }
        waitFor { assertNotEquals("red", getClusterHealthStatus()) }
    }

    private fun cleanupRedClusterTest(indexName: String) {
        try {
            deleteRedHealthTrigger(indexName)
        } finally {
            updateClusterSetting(ManagedIndexSettings.ALLOW_RUNNING_ON_RED_CLUSTER.key, "null", escapeValue = false)
        }
    }

    private fun getClusterHealthStatus(): String =
        client().makeRequest("GET", "/_cluster/health").asMap()["status"] as String

    companion object {
        private const val NONEXISTENT_NODE_NAME = "nonexistent-node-for-red-cluster-test"
        private const val RED_CLUSTER_SKIP_ASSERTION_DELAY_MILLIS = 5_000L
    }
}
