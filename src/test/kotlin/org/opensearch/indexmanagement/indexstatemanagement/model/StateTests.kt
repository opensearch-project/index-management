/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.indexmanagement.indexstatemanagement.model

import com.nhaarman.mockitokotlin2.mock
import com.nhaarman.mockitokotlin2.whenever
import org.opensearch.action.admin.indices.alias.IndicesAliasesRequest
import org.opensearch.cluster.service.ClusterService
import org.opensearch.common.settings.ClusterSettings
import org.opensearch.common.settings.Settings
import org.opensearch.common.unit.TimeValue
import org.opensearch.common.xcontent.XContentFactory
import org.opensearch.core.common.io.stream.StreamInput
import org.opensearch.core.xcontent.NamedXContentRegistry
import org.opensearch.core.xcontent.ToXContent
import org.opensearch.core.xcontent.XContentParser
import org.opensearch.indexmanagement.indexstatemanagement.ISMActionsParser
import org.opensearch.indexmanagement.indexstatemanagement.IndexMetadataProvider
import org.opensearch.indexmanagement.indexstatemanagement.action.AliasAction
import org.opensearch.indexmanagement.indexstatemanagement.action.TransformAction
import org.opensearch.indexmanagement.indexstatemanagement.action.TransitionsAction
import org.opensearch.indexmanagement.indexstatemanagement.extension.SampleCustomActionParser
import org.opensearch.indexmanagement.indexstatemanagement.randomDeleteActionConfig
import org.opensearch.indexmanagement.indexstatemanagement.randomReplicaCountActionConfig
import org.opensearch.indexmanagement.indexstatemanagement.randomState
import org.opensearch.indexmanagement.indexstatemanagement.randomTransformActionConfig
import org.opensearch.indexmanagement.indexstatemanagement.randomTransition
import org.opensearch.indexmanagement.indexstatemanagement.settings.ManagedIndexSettings
import org.opensearch.indexmanagement.indexstatemanagement.toJsonString
import org.opensearch.indexmanagement.opensearchapi.string
import org.opensearch.indexmanagement.spi.indexstatemanagement.Action
import org.opensearch.indexmanagement.spi.indexstatemanagement.ActionParser
import org.opensearch.indexmanagement.spi.indexstatemanagement.model.ActionRetry
import org.opensearch.indexmanagement.spi.indexstatemanagement.model.ActionTimeout
import org.opensearch.indexmanagement.spi.indexstatemanagement.model.ManagedIndexMetaData
import org.opensearch.search.SearchModule
import org.opensearch.test.OpenSearchTestCase
import org.opensearch.transport.client.Client
import kotlin.test.assertFailsWith

class StateTests : OpenSearchTestCase() {
    // like the one of a node: the actions that contain queries or aggregations look their parsers up in it
    private val xContentRegistry = NamedXContentRegistry(SearchModule(Settings.EMPTY, emptyList()).namedXContents)

    fun `test invalid state name`() {
        assertFailsWith(IllegalArgumentException::class, "Expected IllegalArgumentException for blank state name") {
            State(" ", emptyList(), emptyList())
        }

        assertFailsWith(IllegalArgumentException::class, "Expected IllegalArgumentException for empty state name") {
            State("", emptyList(), emptyList())
        }
    }

    fun `test transitions disallowed if using delete`() {
        assertFailsWith(IllegalArgumentException::class, "Expected IllegalArgumentException for transitions when using delete") {
            randomState(actions = listOf(randomDeleteActionConfig()), transitions = listOf(randomTransition()))
        }
    }

    fun `test action disallowed if used after delete`() {
        assertFailsWith(IllegalArgumentException::class, "Expected IllegalArgumentException for action if used after delete") {
            randomState(actions = listOf(randomDeleteActionConfig(), randomReplicaCountActionConfig()))
        }
    }

    fun `test the action to execute is a copy of the action of the state`() {
        val aliasAction = AliasAction(listOf(IndicesAliasesRequest.AliasActions.add().aliases("my-alias")), 0)
        val state = randomState(actions = listOf(aliasAction))

        val action = state.getActionToExecute(managedIndexMetaData(), indexMetadataProvider(), xContentRegistry)

        assertTrue("Expected an alias action but got $action", action is AliasAction)
        assertNotSame("The state must hand out a copy, not its own action", aliasAction, action)
        assertEquals(aliasAction.toJsonString(), (action as AliasAction).toJsonString())
        // what the steps of an action do to it while they run must not reach the action of the state, and so not the policy
        action.actions.forEach { it.indices("my-index") }
        assertTrue("The action of the state got an index", aliasAction.actions.all { it.indices().isNullOrEmpty() })
    }

    fun `test the action to execute keeps the timeout and the retry of the action`() {
        val aliasAction = AliasAction(listOf(IndicesAliasesRequest.AliasActions.add().aliases("my-alias")), 0)
        aliasAction.configTimeout = ActionTimeout(TimeValue.timeValueMinutes(5))
        aliasAction.configRetry = ActionRetry(7)
        val state = randomState(actions = listOf(aliasAction))

        val action = state.getActionToExecute(managedIndexMetaData(), indexMetadataProvider(), xContentRegistry)!!

        assertEquals(aliasAction.configTimeout, action.configTimeout)
        assertEquals(aliasAction.configRetry, action.configRetry)
    }

    // The transform action contains a query and aggregations: they are parsed with the registry of the cluster, so the copy needs it
    fun `test the action to execute is a copy of a transform action`() {
        val transformAction = randomTransformActionConfig()
        val state = randomState(actions = listOf(transformAction))

        val action = state.getActionToExecute(managedIndexMetaData(), indexMetadataProvider(), xContentRegistry)

        assertTrue("Expected a transform action but got $action", action is TransformAction)
        assertNotSame("The state must hand out a copy, not its own action", transformAction, action)
        assertEquals(transformAction.toJson(), action!!.toJson())
    }

    fun `test the action of the state is used when a copy cannot be made`() {
        ISMActionsParser.instance.addParser(UnparsableActionParser(), "testExtension")
        try {
            val customAction = SampleCustomActionParser.SampleCustomAction(5, 0)
            val state = randomState(actions = listOf(customAction))

            val action = state.getActionToExecute(managedIndexMetaData(), indexMetadataProvider(), xContentRegistry)

            assertSame("The run must go on with the action of the policy", customAction, action)
        } finally {
            ISMActionsParser.instance.parsers.removeIf { it.getActionType() == SampleCustomActionParser.SampleCustomAction.name }
        }
    }

    fun `test the transitions action skips the conditions only when asked to`() {
        val state = randomState(actions = emptyList(), transitions = listOf(randomTransition()))

        val default = state.getActionToExecute(managedIndexMetaData(), indexMetadataProvider(), xContentRegistry) as TransitionsAction
        val skipping = state.getActionToExecute(managedIndexMetaData(), indexMetadataProvider(), xContentRegistry, skipTransitionConditions = true) as TransitionsAction

        assertFalse(default.skipConditions)
        assertTrue(skipping.skipConditions)
    }

    fun `test the transitions action is not copied`() {
        val state = randomState(actions = emptyList(), transitions = listOf(randomTransition()))

        val action = state.getActionToExecute(managedIndexMetaData(), indexMetadataProvider(), xContentRegistry)

        assertTrue("Expected the transitions action but got $action", action is TransitionsAction)
    }

    private fun Action.toJson(): String =
        XContentFactory.jsonBuilder().let { toXContent(it, ToXContent.EMPTY_PARAMS).string() }

    private fun managedIndexMetaData() = ManagedIndexMetaData("my-index", "indexUuid", "policy_id", null, null, null, null, null, null, null, null, null, null, null)

    // only the transitions action uses it, the tests need a real one because the class is final
    private fun indexMetadataProvider(): IndexMetadataProvider {
        val clusterService: ClusterService = mock()
        whenever(clusterService.clusterSettings).thenReturn(ClusterSettings(Settings.EMPTY, setOf(ManagedIndexSettings.RESTRICTED_INDEX_PATTERN)))
        return IndexMetadataProvider(Settings.EMPTY, mock<Client>(), clusterService, mutableMapOf())
    }
}

// A parser that rejects what its action writes, like an extension whose parser does not match its action
private class UnparsableActionParser : ActionParser() {
    override fun fromStreamInput(sin: StreamInput): Action = throw UnsupportedOperationException()

    override fun fromXContent(xcp: XContentParser, index: Int): Action = throw IllegalArgumentException("The action cannot be parsed")

    override fun getActionType(): String = SampleCustomActionParser.SampleCustomAction.name
}
