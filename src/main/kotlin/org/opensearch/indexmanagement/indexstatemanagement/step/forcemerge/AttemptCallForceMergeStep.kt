/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.indexmanagement.indexstatemanagement.step.forcemerge

import kotlinx.coroutines.CoroutineName
import kotlinx.coroutines.Deferred
import kotlinx.coroutines.DelicateCoroutinesApi
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.GlobalScope
import kotlinx.coroutines.async
import kotlinx.coroutines.withTimeoutOrNull
import org.apache.logging.log4j.LogManager
import org.opensearch.ExceptionsHelper
import org.opensearch.action.admin.indices.forcemerge.ForceMergeRequest
import org.opensearch.action.admin.indices.forcemerge.ForceMergeResponse
import org.opensearch.core.rest.RestStatus
import org.opensearch.indexmanagement.indexstatemanagement.action.ForceMergeAction
import org.opensearch.indexmanagement.opensearchapi.getUsefulCauseString
import org.opensearch.indexmanagement.opensearchapi.suspendUntil
import org.opensearch.indexmanagement.spi.indexstatemanagement.Step
import org.opensearch.indexmanagement.spi.indexstatemanagement.model.ActionProperties
import org.opensearch.indexmanagement.spi.indexstatemanagement.model.ManagedIndexMetaData
import org.opensearch.indexmanagement.spi.indexstatemanagement.model.StepMetaData
import org.opensearch.transport.RemoteTransportException

class AttemptCallForceMergeStep(private val action: ForceMergeAction) : Step(name) {
    private val logger = LogManager.getLogger(javaClass)
    private var stepStatus = StepStatus.STARTING
    private var info: Map<String, Any>? = null

    @OptIn(DelicateCoroutinesApi::class)
    @Suppress("TooGenericExceptionCaught")
    override suspend fun execute(): AttemptCallForceMergeStep {
        val context = this.context ?: return this
        val indexName = context.metadata.index
        try {
            val request = ForceMergeRequest(indexName).maxNumSegments(action.maxNumSegments)
            val answer =
                GlobalScope.async<ForceMergeResponse>(Dispatchers.IO + CoroutineName("ISM-ForceMerge-$indexName")) {
                    context.client.admin().indices().suspendUntil { forceMerge(request, it) }
                }

            val response = withTimeoutOrNull(WAIT_FOR_ANSWER_MILLIS) { answer.await() }
            if (response == null) {
                logger.info(getStoppedWaitingMessage(indexName))
                answer.invokeOnCompletion { cause -> logLateAnswer(indexName, answer, cause) }
                stepStatus = StepStatus.COMPLETED
                info = mapOf("message" to getSuccessfulCallMessage(indexName))
            } else if (response.status == RestStatus.OK) {
                logger.info(getSuccessMessage(indexName))
                stepStatus = StepStatus.COMPLETED
                info = mapOf("message" to getSuccessMessage(indexName))
            } else {
                logShardFailures(getShardFailuresMessage(indexName), response)
                stepStatus = StepStatus.FAILED
                info =
                    mapOf(
                        "message" to getFailedMessage(indexName),
                        "status" to response.status,
                        "shard_failures" to shardFailureCauses(response),
                    )
            }
        } catch (e: RemoteTransportException) {
            handleException(indexName, ExceptionsHelper.unwrapCause(e) as Exception)
        } catch (e: Exception) {
            handleException(indexName, e)
        }

        return this
    }

    @OptIn(ExperimentalCoroutinesApi::class)
    private fun logLateAnswer(indexName: String, answer: Deferred<ForceMergeResponse>, cause: Throwable?) {
        when {
            cause != null -> logger.error(getLateFailureMessage(indexName), cause)
            answer.getCompleted().status == RestStatus.OK -> logger.info(getLateSuccessMessage(indexName))
            else -> logShardFailures(getLateShardFailuresMessage(indexName), answer.getCompleted())
        }
    }

    private fun logShardFailures(message: String, response: ForceMergeResponse) {
        logger.warn(
            "{} status={} failed_shards={}/{} shard_failures={}",
            message, response.status, response.failedShards, response.totalShards, shardFailureCauses(response),
        )
    }

    private fun shardFailureCauses(response: ForceMergeResponse) = response.shardFailures.map { it.getUsefulCauseString() }

    private fun handleException(indexName: String, e: Exception) {
        val message = getFailedMessage(indexName)
        logger.error(message, e)
        stepStatus = StepStatus.FAILED
        val mutableInfo = mutableMapOf("message" to message)
        val errorMessage = e.message
        if (errorMessage != null) mutableInfo["cause"] = errorMessage
        info = mutableInfo.toMap()
    }

    override fun getUpdatedManagedIndexMetadata(currentMetadata: ManagedIndexMetaData): ManagedIndexMetaData {
        // Saving maxNumSegments in ActionProperties after the force merge operation has begun so that if a ChangePolicy occurred
        // in between this step and WaitForForceMergeStep, a cached segment count expected from the operation is available
        val currentActionMetaData = currentMetadata.actionMetaData
        return currentMetadata.copy(
            actionMetaData = currentActionMetaData?.copy(actionProperties = ActionProperties(maxNumSegments = action.maxNumSegments)),
            stepMetaData = StepMetaData(name, getStepStartTime(currentMetadata).toEpochMilli(), stepStatus),
            transitionTo = null,
            info = info,
        )
    }

    override fun isIdempotent() = false

    companion object {
        const val name = "attempt_call_force_merge"
        const val WAIT_FOR_ANSWER_MILLIS = 10_000L

        fun getFailedMessage(index: String) = "Failed to start force merge [index=$index]"

        fun getStoppedWaitingMessage(index: String) =
            "Force merge still running after $WAIT_FOR_ANSWER_MILLIS ms, the step stopped waiting for it [index=$index]"

        fun getLateFailureMessage(index: String) = "Force merge failed after the step stopped waiting for it [index=$index]"

        fun getShardFailuresMessage(index: String) = "Force merge finished with shard failures [index=$index]"

        fun getLateShardFailuresMessage(index: String) = "Force merge finished with shard failures after the step stopped waiting for it [index=$index]"

        fun getLateSuccessMessage(index: String) = "Force merge completed after the step stopped waiting for it [index=$index]"

        fun getSuccessfulCallMessage(index: String) = "Successfully called force merge [index=$index]"

        fun getSuccessMessage(index: String) = "Successfully completed force merge [index=$index]"
    }
}
