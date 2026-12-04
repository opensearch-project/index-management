/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.indexmanagement.controlcenter.notification.action.index

import org.apache.logging.log4j.LogManager
import org.opensearch.ExceptionsHelper
import org.opensearch.OpenSearchStatusException
import org.opensearch.action.DocWriteRequest
import org.opensearch.action.index.IndexRequest
import org.opensearch.action.index.IndexResponse
import org.opensearch.action.support.ActionFilters
import org.opensearch.action.support.ContextPreservingActionListener
import org.opensearch.action.support.HandledTransportAction
import org.opensearch.action.support.WriteRequest
import org.opensearch.action.support.clustermanager.AcknowledgedResponse
import org.opensearch.cluster.service.ClusterService
import org.opensearch.common.inject.Inject
import org.opensearch.common.xcontent.XContentFactory
import org.opensearch.commons.ConfigConstants
import org.opensearch.commons.authuser.User
import org.opensearch.commons.notifications.NotificationsPluginInterface
import org.opensearch.commons.notifications.action.GetNotificationConfigRequest
import org.opensearch.core.action.ActionListener
import org.opensearch.core.rest.RestStatus
import org.opensearch.core.xcontent.NamedXContentRegistry
import org.opensearch.indexmanagement.IndexManagementPlugin
import org.opensearch.indexmanagement.controlcenter.notification.ControlCenterIndices
import org.opensearch.indexmanagement.controlcenter.notification.LRONConfigResponse
import org.opensearch.indexmanagement.controlcenter.notification.util.getDocID
import org.opensearch.indexmanagement.controlcenter.notification.util.getPriority
import org.opensearch.indexmanagement.util.SecurityUtils
import org.opensearch.tasks.Task
import org.opensearch.transport.TransportService
import org.opensearch.transport.client.node.NodeClient

@Suppress("LongParameterList")
class TransportIndexLRONConfigAction
@Inject
constructor(
    val client: NodeClient,
    transportService: TransportService,
    actionFilters: ActionFilters,
    val clusterService: ClusterService,
    val controlCenterIndices: ControlCenterIndices,
    val xContentRegistry: NamedXContentRegistry,
) : HandledTransportAction<IndexLRONConfigRequest, LRONConfigResponse>(
    IndexLRONConfigAction.NAME, transportService, actionFilters, ::IndexLRONConfigRequest,
) {
    private val log = LogManager.getLogger(javaClass)

    override fun doExecute(task: Task, request: IndexLRONConfigRequest, listener: ActionListener<LRONConfigResponse>) {
        IndexLRONConfigHandler(client, listener, request).start()
    }

    inner class IndexLRONConfigHandler(
        private val client: NodeClient,
        private val actionListener: ActionListener<LRONConfigResponse>,
        private val request: IndexLRONConfigRequest,
        private val user: User? = SecurityUtils.buildUser(client.threadPool().threadContext),
        private val docId: String = getDocID(request.lronConfig.taskId, request.lronConfig.actionName),
    ) {
        fun start() {
            log.debug(
                "User and roles string from thread context: ${client.threadPool().threadContext.getTransient<String>(
                    ConfigConstants.OPENSEARCH_SECURITY_USER_INFO_THREAD_CONTEXT,
                )}",
            )
            client.threadPool().threadContext.stashContext().use {
                // we use dryRun to help check permission and do request validation
                if (request.dryRun) {
                    validate()
                    return
                }
                controlCenterIndices.checkAndUpdateControlCenterIndex(
                    ActionListener.wrap(::onCreateMappingsResponse, actionListener::onFailure),
                )
            }
        }

        private fun onCreateMappingsResponse(response: AcknowledgedResponse) {
            if (response.isAcknowledged) {
                log.info("Successfully created or updated ${IndexManagementPlugin.CONTROL_CENTER_INDEX} with newest mappings.")
                validate()
            } else {
                val message = "Unable to create or update ${IndexManagementPlugin.CONTROL_CENTER_INDEX} with newest mapping."
                log.error(message)
                actionListener.onFailure(OpenSearchStatusException(message, RestStatus.INTERNAL_SERVER_ERROR))
            }
        }

        private fun validate() {
            // check whether the node id in task id exists
            if (null != request.lronConfig.taskId && null == clusterService.state().nodes.get(request.lronConfig.taskId.nodeId)) {
                actionListener.onFailure(IllegalArgumentException("Illegal taskID. NodeID not exists."))
                return
            }
            validateChannels(channelsToCheck(), emptyList())
        }

        /**
         * The channels that have to exist. None are looked up for a dry run, which Dashboards uses to find out whether a user may edit
         * configs at all (with a made up channel ID), nor for a config that is disabled: the notifications page sends the channels of
         * the config again when an action is turned off, and a channel that was deleted since must not keep the user from doing that.
         */
        private fun channelsToCheck(): List<String> {
            if (request.dryRun || !request.lronConfig.lronCondition.isEnabled()) return emptyList()
            return request.lronConfig.channels?.map { it.id }?.distinct().orEmpty()
        }

        /**
         * Checks that every channel of the config exists in the Notifications plugin, one after the other, and stores the config when
         * they all do. Without the check a config with a wrong channel ID is stored, and the problem only shows up when a notification
         * is sent.
         */
        private fun validateChannels(remaining: List<String>, missing: List<String>) {
            if (remaining.isEmpty()) {
                if (missing.isEmpty()) {
                    putLRONConfig()
                } else {
                    actionListener.onFailure(IllegalArgumentException("Illegal channels. Channel IDs do not exist: $missing"))
                }
                return
            }

            val channelId = remaining.first()
            channelExists(
                channelId,
                ActionListener.wrap(
                    { exists -> validateChannels(remaining.drop(1), if (exists) missing else missing + channelId) },
                    actionListener::onFailure,
                ),
            )
        }

        /**
         * Looks the channel up the way [org.opensearch.indexmanagement.common.model.notification.Channel.sendNotification] resolves it
         * when a notification is sent: from a stashed context with the user of the config set, so a config is accepted exactly when
         * sending to its channels can find them. This also keeps the permissions ISM users need unchanged.
         */
        private fun channelExists(channelId: String, listener: ActionListener<Boolean>) {
            val threadContext = client.threadPool().threadContext
            // the callback of the lookup has to run in the context this started in, not in the one of the lookup
            val restorableContext = threadContext.newRestorableContext(false)
            threadContext.stashContext().use {
                threadContext.putTransient(ConfigConstants.OPENSEARCH_SECURITY_USER_INFO_THREAD_CONTEXT, SecurityUtils.generateUserString(user))
                NotificationsPluginInterface.getNotificationConfig(
                    client,
                    GetNotificationConfigRequest(setOf(channelId)),
                    ContextPreservingActionListener(
                        restorableContext,
                        ActionListener.wrap(
                            { response -> listener.onResponse(response.searchResult.objectList.any { it.configId == channelId }) },
                            { e ->
                                val cause = ExceptionsHelper.unwrapCause(e)
                                if (cause is OpenSearchStatusException && cause.status() == RestStatus.NOT_FOUND) {
                                    listener.onResponse(false)
                                } else {
                                    listener.onFailure(cause as? Exception ?: e)
                                }
                            },
                        ),
                    ),
                )
            }
        }

        private fun putLRONConfig() {
            val lronConfig =
                request.lronConfig.copy(
                    user = this.user,
                    priority = getPriority(request.lronConfig.taskId, request.lronConfig.actionName),
                )

            if (request.dryRun) {
                actionListener.onResponse(LRONConfigResponse(docId, lronConfig))
                return
            }

            val indexRequest =
                IndexRequest(IndexManagementPlugin.CONTROL_CENTER_INDEX)
                    .setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE)
                    .source(lronConfig.toXContent(XContentFactory.jsonBuilder()))
                    .id(docId)
                    .timeout(IndexRequest.DEFAULT_TIMEOUT)
            if (!request.isUpdate) {
                indexRequest.opType(DocWriteRequest.OpType.CREATE)
            }

            client.index(
                indexRequest,
                object : ActionListener<IndexResponse> {
                    override fun onResponse(response: IndexResponse) {
                        if (response.shardInfo.failed > 0) {
                            val failureReasons = response.shardInfo.failures.joinToString(",") { it.reason() }
                            actionListener.onFailure(OpenSearchStatusException(failureReasons, response.status()))
                        } else {
                            actionListener.onResponse(
                                LRONConfigResponse(
                                    response.id,
                                    lronConfig,
                                ),
                            )
                        }
                    }

                    override fun onFailure(e: Exception) {
                        actionListener.onFailure(ExceptionsHelper.unwrapCause(e) as Exception)
                    }
                },
            )
        }
    }
}
