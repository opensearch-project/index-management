/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.indexmanagement.indexstatemanagement.extension

import org.junit.After
import org.opensearch.action.admin.indices.alias.IndicesAliasesRequest
import org.opensearch.common.settings.Settings
import org.opensearch.common.unit.TimeValue
import org.opensearch.common.xcontent.LoggingDeprecationHandler
import org.opensearch.common.xcontent.XContentFactory
import org.opensearch.common.xcontent.XContentType
import org.opensearch.core.xcontent.NamedXContentRegistry
import org.opensearch.core.xcontent.ToXContent
import org.opensearch.indexmanagement.indexstatemanagement.ISMActionsParser
import org.opensearch.indexmanagement.indexstatemanagement.action.AliasAction
import org.opensearch.indexmanagement.indexstatemanagement.randomAllocationActionConfig
import org.opensearch.indexmanagement.indexstatemanagement.randomCloseActionConfig
import org.opensearch.indexmanagement.indexstatemanagement.randomDeleteActionConfig
import org.opensearch.indexmanagement.indexstatemanagement.randomForceMergeActionConfig
import org.opensearch.indexmanagement.indexstatemanagement.randomIndexPriorityActionConfig
import org.opensearch.indexmanagement.indexstatemanagement.randomNotificationActionConfig
import org.opensearch.indexmanagement.indexstatemanagement.randomOpenActionConfig
import org.opensearch.indexmanagement.indexstatemanagement.randomReadOnlyActionConfig
import org.opensearch.indexmanagement.indexstatemanagement.randomReadWriteActionConfig
import org.opensearch.indexmanagement.indexstatemanagement.randomReplicaCountActionConfig
import org.opensearch.indexmanagement.indexstatemanagement.randomRolloverActionConfig
import org.opensearch.indexmanagement.indexstatemanagement.randomRollupActionConfig
import org.opensearch.indexmanagement.indexstatemanagement.randomSnapshotActionConfig
import org.opensearch.indexmanagement.indexstatemanagement.randomTransformActionConfig
import org.opensearch.indexmanagement.opensearchapi.convertToMap
import org.opensearch.indexmanagement.opensearchapi.string
import org.opensearch.indexmanagement.spi.indexstatemanagement.Action
import org.opensearch.indexmanagement.spi.indexstatemanagement.model.ActionRetry
import org.opensearch.indexmanagement.spi.indexstatemanagement.model.ActionTimeout
import org.opensearch.search.SearchModule
import org.opensearch.test.OpenSearchTestCase
import kotlin.test.assertFailsWith

class ISMActionsParserTests : OpenSearchTestCase() {
    val extensionName = "testExtension"

    // like the one of a node: the transform action contains a query and aggregations, which look their parsers up in it
    private val xContentRegistry = NamedXContentRegistry(SearchModule(Settings.EMPTY, emptyList()).namedXContents)

    /*
     * If any tests added the custom action parser, it should be removed from the static instance to not impact other tests
     */
    @After
    @Suppress("UnusedPrivateMember")
    private fun removeCustomActionParser() {
        ISMActionsParser.instance.parsers.removeIf { it.getActionType() == SampleCustomActionParser.SampleCustomAction.name }
    }

    fun `test duplicate action names fail`() {
        val customActionParser = SampleCustomActionParser()
        // Duplicate custom parser names should fail
        ISMActionsParser.instance.addParser(customActionParser, extensionName)
        assertFailsWith<IllegalArgumentException>("Expected IllegalArgumentException for duplicate action names") {
            ISMActionsParser.instance.addParser(customActionParser, extensionName)
        }
        // Adding any duplicate parser should fail
        assertFailsWith<IllegalArgumentException>("Expected IllegalArgumentException for duplicate action names") {
            val randomExistingParser = ISMActionsParser.instance.parsers.random()
            ISMActionsParser.instance.addParser(randomExistingParser, extensionName)
        }
    }

    fun `test custom action parsing`() {
        val customActionParser = SampleCustomActionParser()
        ISMActionsParser.instance.addParser(customActionParser, extensionName)
        val customAction = SampleCustomActionParser.SampleCustomAction(randomInt(), 0)
        val builder = XContentFactory.jsonBuilder()

        val customActionString = customAction.toXContent(builder, ToXContent.EMPTY_PARAMS).string()
        val parser = XContentType.JSON.xContent().createParser(xContentRegistry(), LoggingDeprecationHandler.INSTANCE, customActionString)
        parser.nextToken()
        val parsedCustomAction = ISMActionsParser.instance.parse(parser, 1)
        assertTrue("Action was not set to be custom after parsing", parsedCustomAction.customAction)
        customAction.customAction = true
        assertEquals("Round tripping custom action doesn't work", customAction.convertToMap(), parsedCustomAction.convertToMap())
    }

    fun `test parsing custom action without custom flag`() {
        val customActionParser = SampleCustomActionParser()
        ISMActionsParser.instance.addParser(customActionParser, extensionName)
        val customAction = SampleCustomActionParser.SampleCustomAction(randomInt(), 0)
        customAction.customAction = true

        val customActionString = "{\"retry\":{\"count\":3,\"backoff\":\"exponential\",\"delay\":\"1m\"},\"some_custom_action\":{\"some_int_field\":${customAction.someInt}}}"
        val parser = XContentType.JSON.xContent().createParser(xContentRegistry(), LoggingDeprecationHandler.INSTANCE, customActionString)
        parser.nextToken()
        val parsedCustomAction = ISMActionsParser.instance.parse(parser, 1)
        assertTrue("Action was not set to be custom after parsing", parsedCustomAction.customAction)
        assertEquals("Round tripping custom action doesn't work", customAction.convertToMap(), parsedCustomAction.convertToMap())
        assertTrue("Custom action did not have custom keyword after parsing", parsedCustomAction.convertToMap().containsKey("custom"))
    }

    fun `test parsing custom action with custom flag`() {
        val customActionParser = SampleCustomActionParser()
        ISMActionsParser.instance.addParser(customActionParser, extensionName)
        val customAction = SampleCustomActionParser.SampleCustomAction(randomInt(), 0)
        customAction.customAction = true

        val customActionString = "{\"retry\":{\"count\":3,\"backoff\":\"exponential\",\"delay\":\"1m\"},\"custom\": {\"some_custom_action\":{\"some_int_field\":${customAction.someInt}}}}"
        val parser = XContentType.JSON.xContent().createParser(xContentRegistry(), LoggingDeprecationHandler.INSTANCE, customActionString)
        parser.nextToken()
        val parsedCustomAction = ISMActionsParser.instance.parse(parser, 1)
        assertTrue("Action was not set to be custom after parsing", parsedCustomAction.customAction)
        assertEquals("Round tripping custom action doesn't work", customAction.convertToMap(), parsedCustomAction.convertToMap())
        assertTrue("Custom action did not have custom keyword after parsing", parsedCustomAction.convertToMap().containsKey("custom"))
    }

    fun `test copy keeps the stored form of every action`() {
        val actions =
            listOf(
                randomAllocationActionConfig(require = mapOf("box_type" to "hot")),
                randomCloseActionConfig(),
                randomDeleteActionConfig(),
                randomForceMergeActionConfig(),
                randomIndexPriorityActionConfig(),
                randomNotificationActionConfig(),
                randomOpenActionConfig(),
                randomReadOnlyActionConfig(),
                randomReadWriteActionConfig(),
                randomReplicaCountActionConfig(),
                randomRolloverActionConfig(),
                randomRollupActionConfig(),
                randomSnapshotActionConfig(),
                // contains a query and aggregations, which are parsed with the registry
                randomTransformActionConfig(),
                AliasAction(listOf(IndicesAliasesRequest.AliasActions.add().aliases("my-alias").routing("r1").writeIndex(true)), 0),
            )

        actions.forEach { action ->
            val copy = ISMActionsParser.instance.copy(action, xContentRegistry)

            assertNotSame("The copy of ${action.type} is the same object", action, copy)
            assertEquals(action.type, copy.type)
            assertEquals(action.actionIndex, copy.actionIndex)
            assertEquals(action.customAction, copy.customAction)
            assertEquals("The copy of ${action.type} differs", action.toJson(), copy.toJson())
        }
    }

    fun `test copy keeps the timeout and the retry of the action`() {
        val action = randomDeleteActionConfig()
        action.configTimeout = ActionTimeout(TimeValue.timeValueMinutes(5))
        action.configRetry = ActionRetry(7)

        val copy = ISMActionsParser.instance.copy(action, xContentRegistry)

        assertEquals(action.configTimeout, copy.configTimeout)
        assertEquals(action.configRetry, copy.configRetry)
    }

    fun `test copy of a custom action keeps the custom wrapper`() {
        ISMActionsParser.instance.addParser(SampleCustomActionParser(), extensionName)
        val action = SampleCustomActionParser.SampleCustomAction(5, 2)
        action.customAction = true

        val copy = ISMActionsParser.instance.copy(action, xContentRegistry)

        assertTrue(copy is SampleCustomActionParser.SampleCustomAction)
        assertEquals(5, (copy as SampleCustomActionParser.SampleCustomAction).someInt)
        assertEquals(2, copy.actionIndex)
        assertTrue("The copy of a custom action must stay a custom action", copy.customAction)
        assertEquals(action.toJson(), copy.toJson())
    }

    private fun Action.toJson(): String = XContentFactory.jsonBuilder().let { toXContent(it, ToXContent.EMPTY_PARAMS).string() }
}
