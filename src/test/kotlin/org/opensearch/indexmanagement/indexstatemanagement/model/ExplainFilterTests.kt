/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.indexmanagement.indexstatemanagement.model

import org.opensearch.indexmanagement.spi.indexstatemanagement.model.ActionMetaData
import org.opensearch.indexmanagement.spi.indexstatemanagement.model.ManagedIndexMetaData
import org.opensearch.indexmanagement.spi.indexstatemanagement.model.PolicyRetryInfoMetaData
import org.opensearch.indexmanagement.spi.indexstatemanagement.model.StateMetaData
import org.opensearch.test.OpenSearchTestCase

class ExplainFilterTests : OpenSearchTestCase() {
    fun `test failed filter lists an index only when its failed state matches`() {
        data class Case(val actionFailed: Boolean?, val retryFailed: Boolean?, val filterFailed: Boolean?, val expectListed: Boolean)

        val cases =
            listOf(
                Case(true, true, true, true),
                Case(true, true, false, false),
                Case(true, true, null, true),
                Case(true, false, true, true),
                Case(true, false, false, false),
                Case(true, false, null, true),
                Case(true, null, true, true),
                Case(true, null, false, false),
                Case(true, null, null, true),
                Case(false, true, true, true),
                Case(false, true, false, false),
                Case(false, true, null, true),
                Case(false, false, true, false),
                Case(false, false, false, true),
                Case(false, false, null, true),
                Case(false, null, true, false),
                Case(false, null, false, true),
                Case(false, null, null, true),
                Case(null, true, true, true),
                Case(null, true, false, false),
                Case(null, true, null, true),
                Case(null, false, true, false),
                Case(null, false, false, true),
                Case(null, false, null, true),
                Case(null, null, true, false),
                Case(null, null, false, true),
                Case(null, null, null, true),
            )

        val wrong =
            cases.filter { case ->
                val metaData =
                    ManagedIndexMetaData(
                        "test", "indexUuid", "policy_id", null, null, null, null, null, null, null,
                        case.actionFailed?.let { ActionMetaData("action", null, 0, it, 0, null, null) },
                        null,
                        case.retryFailed?.let { PolicyRetryInfoMetaData(it, 0) },
                        null,
                    )
                ExplainFilter(failed = case.filterFailed).byMetaData(metaData) != case.expectListed
            }

        assertEquals(emptyList<Case>(), wrong)
    }

    fun `test byMetadata`() {
        val stateMetaData = StateMetaData("state", 100)
        val actionMetaData = ActionMetaData("action", null, 0, false, 0, null, null)
        val policyRetryInfoMetaData = PolicyRetryInfoMetaData(false, 1)

        val managedIndexMetaDataAllNull = ManagedIndexMetaData("test", "indexUuid", "policy_id", null, null, null, null, null, null, null, null, null, null, null)
        val managedIndexMetaDataNonNull = ManagedIndexMetaData("test", "indexUuid", "policy_id", null, null, null, null, null, null, stateMetaData, actionMetaData, null, policyRetryInfoMetaData, null)
        val managedIndexMetaDataSomeNull = ManagedIndexMetaData("test", "indexUuid", "policy_id", null, null, null, null, null, null, null, actionMetaData, null, null, null)

        val explainFilter = ExplainFilter(state = "state", actionType = "action", failed = false)

        var res = explainFilter.byMetaData(managedIndexMetaDataAllNull)
        assertFalse(res)

        res = explainFilter.byMetaData(managedIndexMetaDataNonNull)
        assertTrue(res)

        res = explainFilter.byMetaData(managedIndexMetaDataSomeNull)
        assertFalse(res)
    }
}
