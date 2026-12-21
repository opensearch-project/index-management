/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.indexmanagement.indexstatemanagement.transport.action.executemanagedindex

import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.launch
import org.apache.logging.log4j.LogManager
import org.opensearch.ExceptionsHelper
import org.opensearch.OpenSearchSecurityException
import org.opensearch.OpenSearchStatusException
import org.opensearch.action.support.ActionFilters
import org.opensearch.action.support.HandledTransportAction
import org.opensearch.action.support.clustermanager.AcknowledgedResponse
import org.opensearch.cluster.metadata.IndexMetadata
import org.opensearch.cluster.service.ClusterService
import org.opensearch.common.inject.Inject
import org.opensearch.core.action.ActionListener
import org.opensearch.core.rest.RestStatus
import org.opensearch.core.xcontent.NamedXContentRegistry
import org.opensearch.index.IndexNotFoundException
import org.opensearch.indexmanagement.IndexManagementPlugin.Companion.INDEX_MANAGEMENT_INDEX
import org.opensearch.indexmanagement.indexstatemanagement.DefaultIndexMetadataService
import org.opensearch.indexmanagement.indexstatemanagement.IndexMetadataProvider
import org.opensearch.indexmanagement.indexstatemanagement.ManagedIndexRunner
import org.opensearch.indexmanagement.indexstatemanagement.model.ManagedIndexConfig
import org.opensearch.indexmanagement.indexstatemanagement.opensearchapi.getManagedIndexConfig
import org.opensearch.indexmanagement.indexstatemanagement.transport.action.ISMStatusResponse
import org.opensearch.indexmanagement.indexstatemanagement.transport.action.managedIndex.ManagedIndexAction
import org.opensearch.indexmanagement.indexstatemanagement.transport.action.managedIndex.ManagedIndexRequest
import org.opensearch.indexmanagement.indexstatemanagement.util.DEFAULT_INDEX_TYPE
import org.opensearch.indexmanagement.indexstatemanagement.util.FailedIndex
import org.opensearch.indexmanagement.util.IndexManagementException
import org.opensearch.jobscheduler.spi.utils.LockService
import org.opensearch.tasks.Task
import org.opensearch.transport.TransportService
import org.opensearch.transport.client.node.NodeClient

private val log = LogManager.getLogger(TransportExecuteManagedIndexAction::class.java)

@Suppress("LongParameterList")
class TransportExecuteManagedIndexAction
@Inject
constructor(
    val client: NodeClient,
    val transportService: TransportService,
    actionFilters: ActionFilters,
    val clusterService: ClusterService,
    val xContentRegistry: NamedXContentRegistry,
    // the job scheduler plugin binds this to the instance it takes the locks of scheduled runs with
    val lockService: LockService,
    val indexMetadataProvider: IndexMetadataProvider,
) : HandledTransportAction<ExecuteManagedIndexRequest, ISMStatusResponse>(
    ExecuteManagedIndexAction.NAME, transportService, actionFilters, ::ExecuteManagedIndexRequest,
) {
    // Permissions come before anything that tells the caller whether the index exists: no access is a 403, not a 404
    override fun doExecute(task: Task, request: ExecuteManagedIndexRequest, listener: ActionListener<ISMStatusResponse>) {
        client.execute(
            ManagedIndexAction.INSTANCE,
            ManagedIndexRequest().indices(request.index),
            object : ActionListener<AcknowledgedResponse> {
                override fun onResponse(response: AcknowledgedResponse) {
                    runRequest(request, listener)
                }

                override fun onFailure(e: Exception) {
                    listener.onFailure(toFailure(e))
                }
            },
        )
    }

    // The key of the job document: not always the index's own UUID, an extension can have its own UUID setting
    private fun indexUuid(indexMetadata: IndexMetadata): String =
        (indexMetadataProvider.services[DEFAULT_INDEX_TYPE] as DefaultIndexMetadataService).getIndexUUID(indexMetadata)

    /**
     * Runs the job on the node that got the request. The run reads the job document from the primary and takes the job lock, which any node
     * can do, and the job lock keeps it and a scheduled run, which can be on any copy of the config index shard, from overlapping.
     */
    private fun runRequest(request: ExecuteManagedIndexRequest, listener: ActionListener<ISMStatusResponse>) {
        val indexName = request.index
        val state = clusterService.state()
        val indexMetadata = state.metadata().index(indexName)
        if (indexMetadata == null) {
            listener.onFailure(IndexNotFoundException(indexName))
            return
        }
        val indexUuid = indexUuid(indexMetadata)

        when {
            ManagedIndexRunner.isExecutionPaused() ->
                listener.onResponse(toResponse(indexName, indexUuid, ExecuteNowResult.UPGRADE_IN_PROGRESS))

            // no config index means no index is managed
            !state.metadata().hasIndex(INDEX_MANAGEMENT_INDEX) -> listener.onResponse(notManaged(indexName, indexUuid))

            else -> runJob(indexName, indexUuid, request.skipTransitionConditions, listener)
        }
    }

    private fun runJob(
        indexName: String,
        indexUuid: String,
        skipTransitionConditions: Boolean,
        listener: ActionListener<ISMStatusResponse>,
    ) {
        CoroutineScope(Dispatchers.IO).launch {
            try {
                // The coroutine runs on a worker thread without the caller's identity, like a scheduled run, so the job document and the
                // run itself are not subject to the caller's permissions.
                val (config, success) = client.getManagedIndexConfig(indexUuid, xContentRegistry)
                val result = when {
                    !success -> throw OpenSearchStatusException("Failed to get the job document of [$indexName]", RestStatus.INTERNAL_SERVER_ERROR)
                    config == null -> null
                    else -> executeNow(config, skipTransitionConditions)
                }
                listener.onResponse(toResponse(indexName, indexUuid, result))
            } catch (e: Exception) {
                log.error("Failed to execute managed index job for [$indexName]", e)
                listener.onFailure(toFailure(e))
            }
        }
    }

    private suspend fun executeNow(config: ManagedIndexConfig, skipTransitionConditions: Boolean): ExecuteNowResult = when {
        ManagedIndexRunner.isExecutionPaused() -> ExecuteNowResult.UPGRADE_IN_PROGRESS

        // the scheduler does not run a disabled job either
        !config.enabled -> ExecuteNowResult.JOB_DISABLED

        ManagedIndexRunner.runWithLock(config, lockService, skipTransitionConditions) -> ExecuteNowResult.EXECUTED

        else -> ExecuteNowResult.ALREADY_RUNNING
    }

    // Must not throw: an exception here inside the coroutine would leave the caller without any response
    private fun toFailure(e: Exception): Exception {
        val cause = ExceptionsHelper.unwrapCause(e) as? Exception ?: e
        return when {
            // wrap() words every one of these as a missing config index, which is not what is missing here
            cause is IndexNotFoundException -> cause

            cause is OpenSearchSecurityException -> IndexManagementException.wrap(
                OpenSearchStatusException(
                    "User doesn't have required index permissions on the requested index: ${cause.localizedMessage}",
                    RestStatus.FORBIDDEN,
                ),
            )

            // wrap() reads the message without a null check
            cause.message == null -> cause

            else -> IndexManagementException.wrap(cause)
        }
    }

    private fun toResponse(indexName: String, indexUuid: String, result: ExecuteNowResult?): ISMStatusResponse = when (result) {
        ExecuteNowResult.EXECUTED -> ISMStatusResponse(1, emptyList())

        null -> notManaged(indexName, indexUuid)

        ExecuteNowResult.ALREADY_RUNNING -> failed(indexName, indexUuid, "This index's job is already executing, try again shortly")

        ExecuteNowResult.UPGRADE_IN_PROGRESS ->
            failed(indexName, indexUuid, "Execution is paused until all nodes in the cluster are upgraded to the same ISM version")

        ExecuteNowResult.JOB_DISABLED ->
            failed(indexName, indexUuid, "The job of this index is disabled")
    }

    private fun notManaged(indexName: String, indexUuid: String) = failed(indexName, indexUuid, "This index is not being managed.")

    private fun failed(indexName: String, indexUuid: String, reason: String) = ISMStatusResponse(0, listOf(FailedIndex(indexName, indexUuid, reason)))
}
