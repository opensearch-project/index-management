/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.indexmanagement.transform

import org.opensearch.ExceptionsHelper
import org.opensearch.OpenSearchSecurityException
import org.opensearch.action.admin.cluster.health.ClusterHealthAction
import org.opensearch.action.admin.cluster.health.ClusterHealthRequest
import org.opensearch.action.admin.cluster.health.ClusterHealthResponse
import org.opensearch.action.admin.indices.mapping.get.GetMappingsRequest
import org.opensearch.action.admin.indices.mapping.get.GetMappingsResponse
import org.opensearch.action.support.IndicesOptions
import org.opensearch.cluster.metadata.IndexNameExpressionResolver
import org.opensearch.cluster.service.ClusterService
import org.opensearch.common.settings.Settings
import org.opensearch.index.IndexNotFoundException
import org.opensearch.indexmanagement.opensearchapi.suspendUntil
import org.opensearch.indexmanagement.transform.exceptions.TransformValidationException
import org.opensearch.indexmanagement.transform.model.Transform
import org.opensearch.indexmanagement.transform.model.TransformValidationResult
import org.opensearch.indexmanagement.transform.settings.TransformSettings
import org.opensearch.monitor.jvm.JvmService
import org.opensearch.transport.RemoteTransportException
import org.opensearch.transport.client.Client

@Suppress("SpreadOperator", "ReturnCount", "ThrowsCount")
class TransformValidator(
    private val indexNameExpressionResolver: IndexNameExpressionResolver,
    private val clusterService: ClusterService,
    private val client: Client,
    val settings: Settings,
    private val jvmService: JvmService,
) {
    @Volatile private var circuitBreakerEnabled = TransformSettings.TRANSFORM_CIRCUIT_BREAKER_ENABLED.get(settings)

    @Volatile private var circuitBreakerJvmThreshold = TransformSettings.TRANSFORM_CIRCUIT_BREAKER_JVM_THRESHOLD.get(settings)

    init {
        clusterService.clusterSettings.addSettingsUpdateConsumer(TransformSettings.TRANSFORM_CIRCUIT_BREAKER_ENABLED) {
            circuitBreakerEnabled = it
        }
        clusterService.clusterSettings.addSettingsUpdateConsumer(TransformSettings.TRANSFORM_CIRCUIT_BREAKER_JVM_THRESHOLD) {
            circuitBreakerJvmThreshold = it
        }
    }

    /**
     * // TODO: When FGAC is supported in transform should check the user has the correct permissions
     * Validates the provided transform. Validation checks include the following:
     * 1. Source index/indices defined in transform exist
     * 2. Groupings defined in transform can be realized using source index/indices
     */
    suspend fun validate(transform: Transform): TransformValidationResult {
        val errorMessage = "Failed to validate the transform job"
        try {
            if (circuitBreakerEnabled && jvmService.stats().mem.heapUsedPercent > circuitBreakerJvmThreshold) {
                return TransformValidationResult(
                    false,
                    listOf("The cluster is breaching the jvm usage threshold [$circuitBreakerJvmThreshold], cannot execute the transform"),
                )
            }
            val concreteIndices = resolveSourceIndices(transform)
            return try {
                validateSourceIndices(transform, concreteIndices)
            } catch (e: Exception) {
                val missingIndex = ExceptionsHelper.unwrapCause(e) as? IndexNotFoundException
                val missingIndexName = missingIndex?.index?.name
                if (
                    missingIndexName != null && missingIndexName in concreteIndices &&
                    isIndirectContinuousSourceIndex(transform, missingIndexName)
                ) {
                    // An index behind a data stream, alias, or pattern can disappear during validation.
                    // Retry once against the current source, validating all surviving and new indices.
                    validateSourceIndices(transform, resolveSourceIndices(transform))
                } else {
                    throw e
                }
            }
        } catch (e: RemoteTransportException) {
            val unwrappedException = ExceptionsHelper.unwrapCause(e) as Exception
            throw TransformValidationException(errorMessage, unwrappedException)
        } catch (e: OpenSearchSecurityException) {
            throw TransformValidationException("$errorMessage - missing required index permissions: ${e.localizedMessage}")
        } catch (e: Exception) {
            throw TransformValidationException(errorMessage, e)
        }
    }

    // A missing explicitly named concrete source is not a transient backing-index failure.
    private fun isIndirectContinuousSourceIndex(transform: Transform, index: String): Boolean =
        transform.continuous && index != transform.sourceIndex

    private fun resolveSourceIndices(transform: Transform): Array<String> =
        indexNameExpressionResolver.concreteIndexNames(clusterService.state(), IndicesOptions.lenientExpand(), true, transform.sourceIndex)

    private suspend fun validateSourceIndices(transform: Transform, concreteIndices: Array<String>): TransformValidationResult {
        if (concreteIndices.isEmpty()) return TransformValidationResult(false, listOf("No specified source index exist in the cluster"))

        val request =
            ClusterHealthRequest()
                .indices(*concreteIndices)
                .waitForYellowStatus()
        val response: ClusterHealthResponse = client.suspendUntil { execute(ClusterHealthAction.INSTANCE, request, it) }
        if (response.isTimedOut) {
            return TransformValidationResult(false, listOf("Cannot determine that the requested source indices are healthy"))
        }
        val issues = concreteIndices.flatMap { index -> validateIndex(index, transform) }
        return TransformValidationResult(issues.isEmpty(), issues)
    }

    /**
     * Internal method to validate grouping defined inside transform can be realized with the index provided.
     * 1. Checks that each field mentioned in transform groupings exist in source index
     * 2. Checks that type of field in index can be grouped as requested
     */
    private suspend fun validateIndex(index: String, transform: Transform): List<String> {
        val request = GetMappingsRequest().indices(index)
        val result: GetMappingsResponse =
            client.admin().indices().suspendUntil { getMappings(request, it) } ?: error("GetMappingResponse for [$index] was null")
        // Some mapping responses omit a disappeared index rather than throwing.
        // Only treat omission as transient when the index is no longer part of the source.
        if (isIndirectContinuousSourceIndex(transform, index) && !result.mappings.containsKey(index) && index !in resolveSourceIndices(transform)) {
            throw IndexNotFoundException(index)
        }
        return validateMappingsResponse(index, result, transform)
    }

    companion object {
        fun validateMappingsResponse(index: String, response: GetMappingsResponse, transform: Transform): List<String> {
            val issues = mutableListOf<String>()
            val indexTypeMappings = response.mappings[index]
            if (indexTypeMappings == null) {
                issues.add("Source index [$index] mappings are empty, cannot validate the job.")
                return issues
            }

            val indexMappingSource = indexTypeMappings.sourceAsMap

            transform.groups.forEach { group ->
                if (!group.canBeRealizedInMappings(indexMappingSource)) {
                    issues.add("Cannot find field [${group.sourceField}] that can be grouped as [${group.type.type}] in [$index].")
                }
            }
            return issues
        }
    }
}
