/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.indexmanagement.controlcenter.notification

import org.apache.hc.core5.http.ContentType
import org.apache.hc.core5.http.io.entity.StringEntity
import org.opensearch.client.ResponseException
import org.opensearch.client.RestClient
import org.opensearch.common.UUIDs
import org.opensearch.common.xcontent.XContentFactory
import org.opensearch.commons.authuser.User
import org.opensearch.core.rest.RestStatus
import org.opensearch.core.tasks.TaskId
import org.opensearch.core.xcontent.ToXContent
import org.opensearch.indexmanagement.IndexManagementPlugin
import org.opensearch.indexmanagement.common.model.notification.Channel
import org.opensearch.indexmanagement.controlcenter.notification.action.get.GetLRONConfigResponse
import org.opensearch.indexmanagement.controlcenter.notification.model.LRONCondition
import org.opensearch.indexmanagement.controlcenter.notification.model.LRONConfig
import org.opensearch.indexmanagement.controlcenter.notification.util.getDocID
import org.opensearch.indexmanagement.controlcenter.notification.util.getPriority
import org.opensearch.indexmanagement.controlcenter.notification.util.supportedActions
import org.opensearch.indexmanagement.makeRequest
import org.opensearch.indexmanagement.opensearchapi.string
import org.opensearch.indexmanagement.randomUser
import org.opensearch.test.OpenSearchTestCase.randomBoolean
import org.opensearch.test.OpenSearchTestCase.randomLong
import org.opensearch.test.rest.OpenSearchRestTestCase

// need to be initialized before used
var nodeIdsInRestIT: Set<String> = emptySet()

@Suppress("UNCHECKED_CAST")
fun initNodeIdsInRestIT(client: RestClient) {
    if (nodeIdsInRestIT.isNotEmpty()) {
        return
    }
    val responseMap =
        OpenSearchRestTestCase.entityAsMap(client.makeRequest("GET", "_nodes"))
    val nodesMap = responseMap["nodes"] as Map<String, Any>
    nodeIdsInRestIT = nodesMap.keys
}

/**
 * Channels that exist in the Notifications plugin during the integration tests: a LRONConfig is rejected when one of its channels does not
 * exist, see [createLRONTestChannels].
 */
val lronTestChannelIds: List<String> = List(10) { "lron-test-channel-${it + 1}" }

/** [count] different channels of [lronTestChannelIds]. */
fun randomLRONTestChannels(count: Int = OpenSearchRestTestCase.randomIntBetween(1, lronTestChannelIds.size)): List<Channel> =
    lronTestChannelIds.shuffled(java.util.Random(OpenSearchRestTestCase.randomLong())).take(count).map { Channel(it) }

/** Creates the channels of [lronTestChannelIds] in the Notifications plugin, the ones that exist already are left as they are. */
fun createLRONTestChannels(client: RestClient) {
    lronTestChannelIds.forEach { channelId ->
        try {
            client.makeRequest(
                "POST", "/_plugins/_notifications/configs", emptyMap(),
                StringEntity(
                    """
                    {
                      "config_id": "$channelId",
                      "name": "$channelId",
                      "config": {
                        "name": "$channelId",
                        "description": "A channel for the LRONConfig integration tests",
                        "config_type": "webhook",
                        "is_enabled": true,
                        "webhook": {
                          "url": "http://127.0.0.1:9/notification"
                        }
                      }
                    }
                    """.trimIndent(),
                    ContentType.APPLICATION_JSON,
                ),
            )
        } catch (e: ResponseException) {
            // left over from an earlier test
            if (RestStatus.fromCode(e.response.statusLine.statusCode) != RestStatus.CONFLICT) throw e
        }
    }
}

fun randomLRONConfig(
    lronCondition: LRONCondition = randomLRONCondition(),
    taskId: TaskId? = randomTaskId(),
    actionName: String? = randomActionName(),
    channels: List<Channel>? = randomLRONTestChannels(),
    user: User? = randomUser(),
): LRONConfig {
    val priority = getPriority(taskId, actionName)
    return LRONConfig(
        lronCondition = lronCondition,
        taskId = taskId,
        actionName = actionName,
        channels = channels,
        user = user,
        priority = priority,
    )
}

fun randomLRONCondition(
    success: Boolean = randomBoolean(),
    failure: Boolean = randomBoolean(),
): LRONCondition = LRONCondition(success, failure)

fun randomTaskId(
    nodeId: String = UUIDs.randomBase64UUID(),
    id: Long = randomLong(),
): TaskId = TaskId(nodeId, id)

fun randomActionName(): String = supportedActions.random()

fun randomLRONConfigResponse(
    lronConfig: LRONConfig = randomLRONConfig(),
): LRONConfigResponse {
    val id = getDocID(lronConfig.taskId, lronConfig.actionName)
    return LRONConfigResponse(
        id = id,
        lronConfig = lronConfig,
    )
}

fun randomGetLRONConfigResponse(
    size: Int = 10,
): GetLRONConfigResponse = GetLRONConfigResponse(
    lronConfigResponses = List(size) { randomLRONConfigResponse() },
    size,
)

fun LRONConfig.toJsonString(params: ToXContent.Params = ToXContent.EMPTY_PARAMS): String =
    this.toXContent(
        XContentFactory.jsonBuilder(), params,
    ).string()

fun getResourceURI(taskId: TaskId?, actionName: String?): String = "${IndexManagementPlugin.LRON_BASE_URI}/${getDocID(taskId, actionName)}"
