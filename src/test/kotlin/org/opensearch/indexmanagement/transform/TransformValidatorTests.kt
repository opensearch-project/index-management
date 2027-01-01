/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.indexmanagement.transform

import com.nhaarman.mockitokotlin2.any
import com.nhaarman.mockitokotlin2.anyVararg
import com.nhaarman.mockitokotlin2.doAnswer
import com.nhaarman.mockitokotlin2.doReturn
import com.nhaarman.mockitokotlin2.eq
import com.nhaarman.mockitokotlin2.mock
import com.nhaarman.mockitokotlin2.whenever
import kotlinx.coroutines.runBlocking
import org.mockito.ArgumentMatchers.anyBoolean
import org.opensearch.OpenSearchSecurityException
import org.opensearch.action.admin.cluster.health.ClusterHealthAction
import org.opensearch.action.admin.cluster.health.ClusterHealthRequest
import org.opensearch.action.admin.cluster.health.ClusterHealthResponse
import org.opensearch.action.admin.indices.mapping.get.GetMappingsRequest
import org.opensearch.action.admin.indices.mapping.get.GetMappingsResponse
import org.opensearch.cluster.ClusterState
import org.opensearch.cluster.metadata.IndexNameExpressionResolver
import org.opensearch.cluster.metadata.MappingMetadata
import org.opensearch.cluster.service.ClusterService
import org.opensearch.common.settings.ClusterSettings
import org.opensearch.common.settings.Settings
import org.opensearch.core.action.ActionListener
import org.opensearch.core.rest.RestStatus
import org.opensearch.index.IndexNotFoundException
import org.opensearch.indexmanagement.common.model.dimension.Terms
import org.opensearch.indexmanagement.transform.exceptions.TransformValidationException
import org.opensearch.indexmanagement.transform.model.Transform
import org.opensearch.indexmanagement.transform.settings.TransformSettings
import org.opensearch.jobscheduler.spi.schedule.IntervalSchedule
import org.opensearch.test.OpenSearchTestCase
import org.opensearch.transport.RemoteTransportException
import org.opensearch.transport.client.AdminClient
import org.opensearch.transport.client.Client
import org.opensearch.transport.client.IndicesAdminClient
import java.time.Instant
import java.time.temporal.ChronoUnit
import kotlin.test.assertFailsWith

class TransformValidatorTests : OpenSearchTestCase() {
    fun `test continuous validation retries when a backing index disappears during health check`() {
        val harness = ValidationHarness(listOf("old", "current"))
        harness.onHealth = { indices ->
            if ("old" in indices) {
                harness.sourceIndices = listOf("current", "rolled")
                throw IndexNotFoundException("old")
            }
        }

        val result = runBlocking { harness.validator.validate(transform()) }

        assertTrue(result.isValid)
        assertEquals(listOf(listOf("old", "current"), listOf("current", "rolled")), harness.healthRequests)
        assertEquals(listOf("current", "rolled"), harness.mappingRequests)
    }

    fun `test continuous validation retries when a backing index disappears during mappings check`() {
        val harness = ValidationHarness(listOf("current", "old"))
        harness.onMappings = { index ->
            if (index == "old") {
                harness.sourceIndices = listOf("current", "rolled")
                throw RemoteTransportException("remote failure", IndexNotFoundException(index))
            }
            validMappings(index)
        }

        val result = runBlocking { harness.validator.validate(transform()) }

        assertTrue(result.isValid)
        assertEquals(listOf(listOf("current", "old"), listOf("current", "rolled")), harness.healthRequests)
        assertEquals(listOf("current", "old", "current", "rolled"), harness.mappingRequests)
    }

    fun `test continuous validation retries when deleted index mappings are omitted`() {
        val harness = ValidationHarness(listOf("old", "current"))
        harness.onMappings = { index ->
            if (index == "old") {
                harness.sourceIndices = listOf("current")
                GetMappingsResponse(emptyMap())
            } else {
                validMappings(index)
            }
        }

        val result = runBlocking { harness.validator.validate(transform()) }

        assertTrue(result.isValid)
        assertEquals(listOf(listOf("old", "current"), listOf("current")), harness.healthRequests)
        assertEquals(listOf("old", "current"), harness.mappingRequests)
    }

    fun `test continuous validation does not succeed when all source indices disappear`() {
        val harness = ValidationHarness(listOf("old"))
        harness.onHealth = {
            harness.sourceIndices = emptyList()
            throw IndexNotFoundException("old")
        }

        val result = runBlocking { harness.validator.validate(transform()) }

        assertFalse(result.isValid)
        assertEquals(listOf("No specified source index exist in the cluster"), result.issues)
        assertEquals(1, harness.healthRequests.size)
        assertTrue(harness.mappingRequests.isEmpty())
    }

    fun `test continuous validation still validates newly resolved indices`() {
        val harness = ValidationHarness(listOf("old", "current"))
        harness.onHealth = { indices ->
            if ("old" in indices) {
                harness.sourceIndices = listOf("current", "rolled")
                throw IndexNotFoundException("old")
            }
        }
        harness.onMappings = { index ->
            if (index == "rolled") GetMappingsResponse(emptyMap()) else validMappings(index)
        }

        val result = runBlocking { harness.validator.validate(transform()) }

        assertFalse(result.isValid)
        assertEquals(listOf("Source index [rolled] mappings are empty, cannot validate the job."), result.issues)
        assertEquals(2, harness.healthRequests.size)
        assertEquals(listOf("current", "rolled"), harness.mappingRequests)
    }

    fun `test empty mappings on a still resolved source remain invalid`() {
        val harness = ValidationHarness(listOf("current"))
        harness.onMappings = { GetMappingsResponse(emptyMap()) }

        val result = runBlocking { harness.validator.validate(transform()) }

        assertFalse(result.isValid)
        assertEquals(listOf("Source index [current] mappings are empty, cannot validate the job."), result.issues)
        assertEquals(1, harness.healthRequests.size)
        assertEquals(listOf("current"), harness.mappingRequests)
    }

    fun `test repeated missing index errors are bounded`() {
        val harness = ValidationHarness(listOf("old", "current"))
        harness.onHealth = { indices ->
            harness.sourceIndices = if ("old" in indices) listOf("current", "rolled") else listOf("rolled")
            throw IndexNotFoundException(indices.first())
        }

        val exception = assertFailsWith<TransformValidationException> {
            runBlocking { harness.validator.validate(transform()) }
        }

        assertTrue(exception.cause is IndexNotFoundException)
        assertEquals("current", (exception.cause as IndexNotFoundException).index.name)
        assertEquals(listOf(listOf("old", "current"), listOf("current", "rolled")), harness.healthRequests)
        assertTrue(harness.mappingRequests.isEmpty())
    }

    fun `test explicit source index failures are not retried`() {
        val harness = ValidationHarness(listOf("logs"))
        harness.onHealth = { throw IndexNotFoundException("logs") }

        val exception = assertFailsWith<TransformValidationException> {
            runBlocking { harness.validator.validate(transform()) }
        }

        assertTrue(exception.cause is IndexNotFoundException)
        assertEquals(1, harness.healthRequests.size)
    }

    fun `test missing index outside resolved source is not retried`() {
        val harness = ValidationHarness(listOf("current"))
        harness.onHealth = { throw IndexNotFoundException("other") }

        val exception = assertFailsWith<TransformValidationException> {
            runBlocking { harness.validator.validate(transform()) }
        }

        assertTrue(exception.cause is IndexNotFoundException)
        assertEquals(1, harness.healthRequests.size)
    }

    fun `test permission failure is not retried`() {
        val harness = ValidationHarness(listOf("current"))
        harness.onMappings = { throw OpenSearchSecurityException("denied", RestStatus.FORBIDDEN) }

        val exception = assertFailsWith<TransformValidationException> {
            runBlocking { harness.validator.validate(transform()) }
        }

        assertTrue(exception.message!!.contains("missing required index permissions"))
        assertEquals(1, harness.healthRequests.size)
        assertEquals(listOf("current"), harness.mappingRequests)
    }

    fun `test non continuous validation does not retry missing source index`() {
        val harness = ValidationHarness(listOf("old", "current"))
        harness.onHealth = { throw IndexNotFoundException("old") }

        val exception = assertFailsWith<TransformValidationException> {
            runBlocking { harness.validator.validate(transform().copy(continuous = false)) }
        }

        assertTrue(exception.cause is IndexNotFoundException)
        assertEquals(1, harness.healthRequests.size)
    }

    private fun transform(): Transform = Transform(
        id = "test-transform",
        schemaVersion = 1L,
        jobSchedule = IntervalSchedule(Instant.EPOCH, 1, ChronoUnit.MINUTES),
        metadataId = null,
        updatedAt = Instant.EPOCH,
        enabled = true,
        enabledAt = Instant.EPOCH,
        description = "test transform",
        sourceIndex = "logs",
        targetIndex = "transform-target",
        pageSize = 100,
        groups = listOf(Terms(sourceField = "category", targetField = "category")),
        continuous = true,
    )

    private class ValidationHarness(initialIndices: List<String>) {
        var sourceIndices = initialIndices
        val healthRequests = mutableListOf<List<String>>()
        val mappingRequests = mutableListOf<String>()
        var onHealth: (List<String>) -> Unit = {}
        var onMappings: (String) -> GetMappingsResponse = { validMappings(it) }

        val validator: TransformValidator

        init {
            val settings = Settings.builder().put(TransformSettings.TRANSFORM_CIRCUIT_BREAKER_ENABLED.key, false).build()
            val clusterSettings = ClusterSettings(
                settings,
                setOf(TransformSettings.TRANSFORM_CIRCUIT_BREAKER_ENABLED, TransformSettings.TRANSFORM_CIRCUIT_BREAKER_JVM_THRESHOLD),
            )
            val clusterState = mock<ClusterState>()
            val clusterService = mock<ClusterService> {
                on { state() } doReturn clusterState
                on { getClusterSettings() } doReturn clusterSettings
            }
            val resolver = mock<IndexNameExpressionResolver> {
                doAnswer { sourceIndices.toTypedArray() }.whenever(this.mock).concreteIndexNames(any(), any(), anyBoolean(), anyVararg<String>())
            }
            val indicesClient = mock<IndicesAdminClient> {
                doAnswer { invocation ->
                    val index = invocation.getArgument<GetMappingsRequest>(0).indices().single()
                    val listener = invocation.getArgument<ActionListener<GetMappingsResponse>>(1)
                    mappingRequests.add(index)
                    try {
                        listener.onResponse(onMappings(index))
                    } catch (e: Exception) {
                        listener.onFailure(e)
                    }
                }.whenever(this.mock).getMappings(any(), any())
            }
            val adminClient = mock<AdminClient> { on { indices() } doReturn indicesClient }
            val client = mock<Client> {
                on { admin() } doReturn adminClient
                doAnswer { invocation ->
                    val indices = invocation.getArgument<ClusterHealthRequest>(1).indices().toList()
                    val listener = invocation.getArgument<ActionListener<ClusterHealthResponse>>(2)
                    healthRequests.add(indices)
                    try {
                        onHealth(indices)
                        listener.onResponse(mock<ClusterHealthResponse>())
                    } catch (e: Exception) {
                        listener.onFailure(e)
                    }
                }.whenever(this.mock).execute(eq(ClusterHealthAction.INSTANCE), any<ClusterHealthRequest>(), any<ActionListener<ClusterHealthResponse>>())
            }
            validator = TransformValidator(resolver, clusterService, client, settings, mock())
        }
    }

    companion object {
        private fun validMappings(index: String): GetMappingsResponse = GetMappingsResponse(
            mapOf(index to MappingMetadata("_doc", mapOf("properties" to mapOf("category" to mapOf("type" to "keyword"))))),
        )
    }
}
