/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.indexmanagement.rollup.action.stop

import com.nhaarman.mockitokotlin2.any
import com.nhaarman.mockitokotlin2.doAnswer
import com.nhaarman.mockitokotlin2.doReturn
import com.nhaarman.mockitokotlin2.mock
import com.nhaarman.mockitokotlin2.whenever
import org.mockito.Mockito
import org.opensearch.OpenSearchStatusException
import org.opensearch.action.DocWriteResponse
import org.opensearch.action.get.GetRequest
import org.opensearch.action.get.GetResponse
import org.opensearch.action.support.ActionFilters
import org.opensearch.action.support.clustermanager.AcknowledgedResponse
import org.opensearch.action.update.UpdateRequest
import org.opensearch.action.update.UpdateResponse
import org.opensearch.cluster.service.ClusterService
import org.opensearch.common.settings.ClusterSettings
import org.opensearch.common.settings.Settings
import org.opensearch.common.util.concurrent.ThreadContext
import org.opensearch.core.action.ActionListener
import org.opensearch.core.common.bytes.BytesArray
import org.opensearch.core.index.shard.ShardId
import org.opensearch.core.rest.RestStatus
import org.opensearch.core.xcontent.NamedXContentRegistry
import org.opensearch.core.xcontent.ToXContent
import org.opensearch.index.engine.VersionConflictEngineException
import org.opensearch.index.get.GetResult
import org.opensearch.indexmanagement.IndexManagementPlugin.Companion.INDEX_MANAGEMENT_INDEX
import org.opensearch.indexmanagement.indexstatemanagement.util.WITH_TYPE
import org.opensearch.indexmanagement.rollup.model.RollupMetadata
import org.opensearch.indexmanagement.rollup.randomRollup
import org.opensearch.indexmanagement.rollup.randomRollupMetadata
import org.opensearch.indexmanagement.rollup.toJsonString
import org.opensearch.indexmanagement.settings.IndexManagementSettings
import org.opensearch.search.SearchModule
import org.opensearch.tasks.Task
import org.opensearch.test.OpenSearchTestCase
import org.opensearch.threadpool.ThreadPool
import org.opensearch.transport.TransportService
import org.opensearch.transport.client.Client

class TransportStopRollupActionTests : OpenSearchTestCase() {
    private val shardId = ShardId(INDEX_MANAGEMENT_INDEX, "uuid", 0)
    private val rollup = randomRollup().copy(seqNo = 1, primaryTerm = 1, metadataID = "metadata-id", user = null)
    private val metadataReads = ArrayDeque<RollupMetadata>()
    private val metadataWrites = ArrayDeque<Exception?>()
    private val metadataUpdates = mutableListOf<UpdateRequest>()
    private var jobUpdates = 0

    fun `test stop reads the metadata again after a version conflict`() {
        metadataReads.add(metadata(RollupMetadata.Status.STARTED, seqNo = 10))
        metadataReads.add(metadata(RollupMetadata.Status.FINISHED, seqNo = 11))
        metadataWrites.add(conflict())
        metadataWrites.add(null)

        assertTrue(stop().getOrThrow().isAcknowledged)
        assertEquals(listOf(10L, 11L), metadataUpdates.map { it.ifSeqNo() })
        assertEquals(RollupMetadata.Status.FINISHED.type, writtenStatus(metadataUpdates.last()))
        assertEquals(1, jobUpdates)
    }

    fun `test stop fails after a version conflict on every attempt`() {
        repeat(4) {
            metadataReads.add(metadata(RollupMetadata.Status.STARTED, seqNo = 10L + it))
            metadataWrites.add(conflict())
        }

        assertTrue(stop().exceptionOrNull() is VersionConflictEngineException)
        assertEquals(4, metadataUpdates.size)
        assertEquals(0, jobUpdates)
    }

    fun `test stop returns a metadata write failure that is not a conflict`() {
        metadataReads.add(metadata(RollupMetadata.Status.STARTED, seqNo = 10))
        metadataWrites.add(OpenSearchStatusException("blocked", RestStatus.FORBIDDEN))

        assertEquals(RestStatus.FORBIDDEN, (stop().exceptionOrNull() as OpenSearchStatusException).status())
        assertEquals(1, metadataUpdates.size)
        assertEquals(0, jobUpdates)
    }

    private fun metadata(status: RollupMetadata.Status, seqNo: Long) =
        randomRollupMetadata().copy(id = rollup.metadataID!!, rollupID = rollup.id, status = status, seqNo = seqNo, primaryTerm = 1)

    private fun conflict() = VersionConflictEngineException(shardId, rollup.metadataID, "conflict")

    @Suppress("UNCHECKED_CAST")
    private fun writtenStatus(request: UpdateRequest) =
        (request.doc().sourceAsMap()[RollupMetadata.ROLLUP_METADATA_TYPE] as Map<String, Any>)[RollupMetadata.STATUS_FIELD]

    private fun stop(): Result<AcknowledgedResponse> {
        var result: Result<AcknowledgedResponse>? = null
        action().execute(
            mock<Task>(),
            StopRollupRequest(rollup.id),
            object : ActionListener<AcknowledgedResponse> {
                override fun onResponse(response: AcknowledgedResponse) {
                    result = Result.success(response)
                }

                override fun onFailure(e: Exception) {
                    result = Result.failure(e)
                }
            },
        )
        return result!!
    }

    private fun action(): TransportStopRollupAction {
        val threadPool: ThreadPool = mock { on { threadContext } doReturn ThreadContext(Settings.EMPTY) }
        val client: Client = mock { on { threadPool() } doReturn threadPool }
        doAnswer {
            val request = it.getArgument<GetRequest>(0)
            val source = if (request.id() == rollup.id) rollup.toJsonString() else metadataReads.first().toJsonString(ToXContent.MapParams(mapOf(WITH_TYPE to "true")))
            val seqNo = if (request.id() == rollup.id) rollup.seqNo else metadataReads.removeFirst().seqNo
            it.getArgument<ActionListener<GetResponse>>(1)
                .onResponse(GetResponse(GetResult(INDEX_MANAGEMENT_INDEX, request.id(), seqNo, 1, 1, true, BytesArray(source), emptyMap(), emptyMap())))
        }.whenever(client).get(any<GetRequest>(), any())
        doAnswer {
            val request = it.getArgument<UpdateRequest>(0)
            val listener = it.getArgument<ActionListener<UpdateResponse>>(1)
            val failure = if (request.id() == rollup.id) null else metadataUpdates.add(request).let { metadataWrites.removeFirst() }
            if (request.id() == rollup.id) jobUpdates++
            if (failure != null) {
                listener.onFailure(failure)
            } else {
                listener.onResponse(UpdateResponse(shardId, request.id(), 1, 1, 1, DocWriteResponse.Result.UPDATED))
            }
        }.whenever(client).update(any<UpdateRequest>(), any())
        val clusterService: ClusterService = mock {
            on { clusterSettings } doReturn ClusterSettings(Settings.EMPTY, setOf(IndexManagementSettings.FILTER_BY_BACKEND_ROLES))
        }
        return TransportStopRollupAction(
            mock(defaultAnswer = Mockito.RETURNS_DEEP_STUBS),
            client,
            clusterService,
            Settings.EMPTY,
            ActionFilters(emptySet()),
            NamedXContentRegistry(SearchModule(Settings.EMPTY, emptyList()).namedXContents),
        )
    }
}
