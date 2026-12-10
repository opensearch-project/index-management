/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.indexmanagement.controlcenter.notification.action.index

import com.carrotsearch.randomizedtesting.annotations.ThreadLeakScope
import com.nhaarman.mockitokotlin2.any
import com.nhaarman.mockitokotlin2.doAnswer
import com.nhaarman.mockitokotlin2.mock
import com.nhaarman.mockitokotlin2.whenever
import org.junit.Before
import org.opensearch.OpenSearchStatusException
import org.opensearch.action.ActionRequest
import org.opensearch.action.ActionType
import org.opensearch.action.admin.indices.create.CreateIndexResponse
import org.opensearch.action.index.IndexRequest
import org.opensearch.action.index.IndexResponse
import org.opensearch.action.support.ActionFilters
import org.opensearch.action.support.PlainActionFuture
import org.opensearch.action.support.replication.ReplicationResponse
import org.opensearch.cluster.ClusterState
import org.opensearch.cluster.service.ClusterService
import org.opensearch.common.settings.Settings
import org.opensearch.common.util.concurrent.ThreadContext
import org.opensearch.commons.ConfigConstants
import org.opensearch.commons.notifications.action.GetNotificationConfigRequest
import org.opensearch.commons.notifications.action.GetNotificationConfigResponse
import org.opensearch.commons.notifications.model.ConfigType
import org.opensearch.commons.notifications.model.NotificationConfig
import org.opensearch.commons.notifications.model.NotificationConfigInfo
import org.opensearch.commons.notifications.model.NotificationConfigSearchResult
import org.opensearch.commons.notifications.model.Webhook
import org.opensearch.core.action.ActionListener
import org.opensearch.core.action.ActionResponse
import org.opensearch.core.index.Index
import org.opensearch.core.index.shard.ShardId
import org.opensearch.core.rest.RestStatus
import org.opensearch.core.xcontent.NamedXContentRegistry
import org.opensearch.indexmanagement.common.model.notification.Channel
import org.opensearch.indexmanagement.controlcenter.notification.ControlCenterIndices
import org.opensearch.indexmanagement.controlcenter.notification.LRONConfigResponse
import org.opensearch.indexmanagement.controlcenter.notification.model.LRONConfig
import org.opensearch.indexmanagement.controlcenter.notification.randomActionName
import org.opensearch.indexmanagement.controlcenter.notification.randomLRONCondition
import org.opensearch.indexmanagement.controlcenter.notification.randomLRONConfig
import org.opensearch.tasks.Task
import org.opensearch.test.OpenSearchTestCase
import org.opensearch.threadpool.ThreadPool
import org.opensearch.transport.TransportService
import org.opensearch.transport.client.IndicesAdminClient
import org.opensearch.transport.client.node.NodeClient
import java.time.Instant

@ThreadLeakScope(ThreadLeakScope.Scope.NONE)
class TransportIndexLRONConfigActionTests : OpenSearchTestCase() {
    private val threadContext = ThreadContext(Settings.EMPTY)
    private val userInfoKey = ConfigConstants.OPENSEARCH_SECURITY_USER_INFO_THREAD_CONTEXT
    private lateinit var threadPool: ThreadPool
    private lateinit var clusterService: ClusterService
    private lateinit var controlCenterIndices: ControlCenterIndices

    @Before
    @Suppress("UNCHECKED_CAST")
    fun setup() {
        threadPool = mock()
        whenever(threadPool.threadContext).thenReturn(threadContext)
        // a cluster without the control center index: it is created, which this answers
        clusterService = mock()
        whenever(clusterService.state()).thenReturn(ClusterState.EMPTY_STATE)
        val indicesAdminClient: IndicesAdminClient = mock()
        doAnswer { invocation ->
            (invocation.arguments[1] as ActionListener<CreateIndexResponse>).onResponse(CreateIndexResponse(true, true, "control-center"))
        }.whenever(indicesAdminClient).create(any(), any())
        // a final class, which cannot be mocked
        controlCenterIndices = ControlCenterIndices(indicesAdminClient, clusterService)
    }

    /** How the Notifications plugin answers a lookup of one channel. */
    private sealed class Lookup {
        object Found : Lookup()

        /** a successful answer without the channel */
        object Empty : Lookup()

        /** the 404 the plugin answers for a config that does not exist */
        object NotFound : Lookup()

        class Failure(val exception: Exception) : Lookup()
    }

    /**
     * Answers the lookups of the channels (and the write of the config) the action sends to the client. A lookup of one channel answers
     * like the Notifications plugin: a not found exception for a channel that does not exist. A lookup of several channels fails with a
     * not found exception naming the missing ones if any of them does not exist, and gets all of them otherwise.
     */
    private inner class FakeClient(private val lookups: Map<String, Lookup>) : NodeClient(Settings.EMPTY, threadPool) {
        // the IDs of every lookup the action made
        val requests = mutableListOf<Set<String>>()
        val userInfoDuringLookup = mutableListOf<String?>()
        val indexRequests = mutableListOf<IndexRequest>()

        @Suppress("UNCHECKED_CAST")
        override fun <Request : ActionRequest, Response : ActionResponse> doExecute(
            action: ActionType<Response>,
            request: Request,
            listener: ActionListener<Response>,
        ) {
            when (request) {
                is GetNotificationConfigRequest -> {
                    val channelIds = request.configIds
                    requests.add(channelIds)
                    userInfoDuringLookup.add(threadContext.getTransient<String>(userInfoKey))
                    val typedListener = listener as ActionListener<GetNotificationConfigResponse>
                    val failure = channelIds.map { lookups.getValue(it) }.filterIsInstance<Lookup.Failure>().firstOrNull()
                    val missing = channelIds.filter { lookups.getValue(it).let { lookup -> lookup is Lookup.NotFound || lookup is Lookup.Empty } }
                    when {
                        failure != null -> typedListener.onFailure(failure.exception)

                        // a lookup of one channel that does not exist, or of several channels of which some do not exist
                        missing.isNotEmpty() && (channelIds.size > 1 || lookups.getValue(missing.first()) is Lookup.NotFound) ->
                            typedListener.onFailure(
                                OpenSearchStatusException(
                                    "NotificationConfig ${if (channelIds.size == 1) missing.first() else missing.toString()} not found",
                                    RestStatus.NOT_FOUND,
                                ),
                            )

                        // a successful answer without the channel
                        missing.isNotEmpty() ->
                            typedListener.onResponse(GetNotificationConfigResponse(NotificationConfigSearchResult(emptyList<NotificationConfigInfo>())))

                        else -> typedListener.onResponse(GetNotificationConfigResponse(searchResultOf(channelIds)))
                    }
                }

                is IndexRequest -> {
                    indexRequests.add(request)
                    val response = IndexResponse(ShardId(Index(request.index(), "uuid"), 0), request.id(), 1L, 1L, 1L, true)
                    // the action reads the shard info of the response to see whether a shard failed
                    response.setShardInfo(ReplicationResponse.ShardInfo(1, 1))
                    (listener as ActionListener<IndexResponse>).onResponse(response)
                }

                else -> throw AssertionError("Unexpected request ${request.javaClass.simpleName}")
            }
        }
    }

    private fun searchResultOf(channelIds: Set<String>): NotificationConfigSearchResult {
        val config = NotificationConfig("name", "description", ConfigType.WEBHOOK, Webhook("http://localhost/hook"), true)
        return NotificationConfigSearchResult(channelIds.map { NotificationConfigInfo(it, Instant.now(), Instant.now(), config) })
    }

    private fun action(client: NodeClient): TransportIndexLRONConfigAction = TransportIndexLRONConfigAction(
        client, mock<TransportService>(), ActionFilters(emptySet()), clusterService, controlCenterIndices, NamedXContentRegistry.EMPTY,
    )

    private fun configWith(vararg channelIds: String): LRONConfig =
        randomLRONConfig(
            // a disabled config is not checked, so the condition must not be a random one that can be disabled
            lronCondition = randomLRONCondition(success = true),
            taskId = null,
            actionName = randomActionName(),
            channels = channelIds.map { Channel(it) },
            user = null,
        )

    private fun run(client: NodeClient, config: LRONConfig, dryRun: Boolean = false): LRONConfigResponse {
        val future = PlainActionFuture.newFuture<LRONConfigResponse>()
        action(client).execute(mock<Task>(), IndexLRONConfigRequest(config, false, dryRun), future)
        return future.actionGet(TIMEOUT_MILLIS)
    }

    fun `test a config with existing channels is accepted`() {
        val client = FakeClient(mapOf("channel-a" to Lookup.Found, "channel-b" to Lookup.Found))
        val config = configWith("channel-a", "channel-b")

        val response = run(client, config)

        assertEquals(config.channels, response.lronConfig.channels)
        assertEquals("All channels are looked up with one call", listOf(setOf("channel-a", "channel-b")), client.requests)
    }

    fun `test a config with channels that do not exist is rejected and names them`() {
        val client = FakeClient(mapOf("channel-a" to Lookup.Found, "channel-b" to Lookup.NotFound, "channel-c" to Lookup.Empty))

        val e = expectThrows(IllegalArgumentException::class.java) { run(client, configWith("channel-a", "channel-b", "channel-c")) }

        assertTrue(e.message, e.message!!.contains("[channel-b, channel-c]"))
        assertFalse(e.message, e.message!!.contains("channel-a"))
        // one lookup of all channels, then one by one to find out which of them are missing
        assertEquals(listOf(setOf("channel-a", "channel-b", "channel-c"), setOf("channel-a"), setOf("channel-b"), setOf("channel-c")), client.requests)
    }

    fun `test a config with a single missing channel is rejected without more lookups`() {
        val client = FakeClient(mapOf("channel-a" to Lookup.NotFound))

        val e = expectThrows(IllegalArgumentException::class.java) { run(client, configWith("channel-a")) }

        assertTrue(e.message, e.message!!.contains("[channel-a]"))
        assertEquals(listOf(setOf("channel-a")), client.requests)
    }

    fun `test a successful lookup that lacks a channel names it without more lookups`() {
        val client = FakeClient(mapOf("channel-a" to Lookup.Empty))

        val e = expectThrows(IllegalArgumentException::class.java) { run(client, configWith("channel-a")) }

        assertTrue(e.message, e.message!!.contains("[channel-a]"))
        assertEquals(listOf(setOf("channel-a")), client.requests)
    }

    fun `test many channels that exist need one lookup`() {
        val ids = (1..20).map { "channel-$it" }
        val client = FakeClient(ids.associateWith { Lookup.Found })

        run(client, configWith(*ids.toTypedArray()), dryRun = false)

        assertEquals(1, client.requests.size)
        assertEquals(ids.toSet(), client.requests.single())
        assertEquals(1, client.indexRequests.size)
    }

    fun `test a config with a missing channel is not stored`() {
        val client = FakeClient(mapOf("channel-a" to Lookup.Found, "channel-b" to Lookup.NotFound))

        expectThrows(IllegalArgumentException::class.java) { run(client, configWith("channel-a", "channel-b"), dryRun = false) }

        assertTrue("A config with a missing channel must not be indexed", client.indexRequests.isEmpty())
    }

    fun `test a config with existing channels is stored`() {
        val client = FakeClient(mapOf("channel-a" to Lookup.Found))

        run(client, configWith("channel-a"), dryRun = false)

        assertEquals(1, client.indexRequests.size)
    }

    fun `test a failed lookup that is not a missing channel fails the request as it is`() {
        val forbidden = OpenSearchStatusException("no permission", RestStatus.FORBIDDEN)
        val client = FakeClient(mapOf("channel-a" to Lookup.Found, "channel-b" to Lookup.Failure(forbidden)))

        val e = expectThrows(OpenSearchStatusException::class.java) { run(client, configWith("channel-a", "channel-b"), dryRun = false) }

        assertEquals(RestStatus.FORBIDDEN, e.status())
        assertEquals("A failure that is not a missing channel must not lead to more lookups", 1, client.requests.size)
        assertTrue("Nothing must be stored when a channel could not be checked", client.indexRequests.isEmpty())
    }

    fun `test a channel that is listed twice is looked up once`() {
        val client = FakeClient(mapOf("channel-a" to Lookup.Found))

        run(client, configWith("channel-a", "channel-a"))

        assertEquals(listOf(setOf("channel-a")), client.requests)
    }

    fun `test a config without channels is not checked`() {
        val client = FakeClient(emptyMap())
        val config = randomLRONConfig(
            lronCondition = randomLRONCondition(success = false, failure = false),
            taskId = null,
            actionName = randomActionName(),
            channels = null,
            user = null,
        )

        run(client, config)

        assertTrue("No channel to look up", client.requests.isEmpty())
    }

    // Dashboards asks with a dry run and a made up channel whether the user may edit configs at all
    fun `test a dry run does not look up the channels`() {
        val client = FakeClient(emptyMap())

        val response = run(client, configWith("test"), dryRun = true)

        assertEquals(listOf(Channel("test")), response.lronConfig.channels)
        assertTrue("A dry run must not look up channels", client.requests.isEmpty())
        assertTrue("A dry run must not store the config", client.indexRequests.isEmpty())
    }

    // The notifications page sends the channels again when an action is turned off, also those that were deleted since
    fun `test a disabled config is stored although its channel does not exist`() {
        val client = FakeClient(emptyMap())
        val config = randomLRONConfig(
            lronCondition = randomLRONCondition(success = false, failure = false),
            taskId = null,
            actionName = randomActionName(),
            channels = listOf(Channel("deleted-channel")),
            user = null,
        )

        run(client, config)

        assertTrue("A disabled config must not look up channels", client.requests.isEmpty())
        assertEquals(1, client.indexRequests.size)
    }

    fun `test channels are looked up as the user of the request`() {
        threadContext.putTransient(userInfoKey, "alice|backend1|role1")
        val client = FakeClient(mapOf("channel-a" to Lookup.Found))

        run(client, configWith("channel-a"))

        val userInfo = client.userInfoDuringLookup.single()
        assertNotNull("The user has to be set for the lookup, like it is when a notification is sent", userInfo)
        assertTrue(userInfo, userInfo!!.startsWith("alice|backend1|role1"))
    }

    fun `test the config is stored in the context the request started in and not in the one of the lookup`() {
        threadContext.putTransient(userInfoKey, "alice|backend1|role1")
        val client = FakeClient(mapOf("channel-a" to Lookup.Found))
        val userInfoWhenStoring = mutableListOf<String?>()
        val recordingClient = object : NodeClient(Settings.EMPTY, threadPool) {
            @Suppress("UNCHECKED_CAST")
            override fun <Request : ActionRequest, Response : ActionResponse> doExecute(
                action: ActionType<Response>,
                request: Request,
                listener: ActionListener<Response>,
            ) {
                if (request is IndexRequest) userInfoWhenStoring.add(threadContext.getTransient<String>(userInfoKey))
                client.execute(action, request, listener)
            }
        }

        run(recordingClient, configWith("channel-a"), dryRun = false)

        assertEquals(1, userInfoWhenStoring.size)
        assertNull("The write must not run with the user set for the lookup", userInfoWhenStoring[0])
    }

    companion object {
        private const val TIMEOUT_MILLIS = 5000L
    }
}
