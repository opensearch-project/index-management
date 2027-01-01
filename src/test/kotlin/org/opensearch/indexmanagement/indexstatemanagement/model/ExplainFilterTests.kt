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
        // action failed, retry failed, filter failed, listed; a null flag means that part of the metadata is absent
        val cases =
            listOf(
                listOf(true, true, true, true),
                listOf(true, true, false, false),
                listOf(true, true, null, true),
                listOf(true, false, true, true),
                listOf(true, false, false, false),
                listOf(true, false, null, true),
                listOf(true, null, true, true),
                listOf(true, null, false, false),
                listOf(true, null, null, true),
                listOf(false, true, true, true),
                listOf(false, true, false, false),
                listOf(false, true, null, true),
                listOf(false, false, true, false),
                listOf(false, false, false, true),
                listOf(false, false, null, true),
                listOf(false, null, true, false),
                listOf(false, null, false, true),
                listOf(false, null, null, true),
                listOf(null, true, true, true),
                listOf(null, true, false, false),
                listOf(null, true, null, true),
                listOf(null, false, true, false),
                listOf(null, false, false, true),
                listOf(null, false, null, true),
                listOf(null, null, true, false),
                listOf(null, null, false, true),
                listOf(null, null, null, true),
            )

        val wrong =
            cases.filter { (actionFailed, retryFailed, failed, listed) ->
                val metaData =
                    ManagedIndexMetaData(
                        "test", "indexUuid", "policy_id", null, null, null, null, null, null, null,
                        actionFailed?.let { ActionMetaData("action", null, 0, it, 0, null, null) },
                        null,
                        retryFailed?.let { PolicyRetryInfoMetaData(it, 0) },
                        null,
                    )
                ExplainFilter(failed = failed).byMetaData(metaData) != listed
            }

        assertEquals("cases as [action failed, retry failed, filter failed, listed]", emptyList<List<Boolean?>>(), wrong)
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
