/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.indexmanagement.opensearchapi

import com.carrotsearch.randomizedtesting.annotations.ThreadLeakScope
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineName
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.asCoroutineDispatcher
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withContext
import org.opensearch.common.settings.Settings
import org.opensearch.common.util.concurrent.ThreadContext
import org.opensearch.commons.ConfigConstants
import org.opensearch.commons.authuser.User
import org.opensearch.indexmanagement.util.SecurityUtils.Companion.INTERNAL_REQUEST
import org.opensearch.test.OpenSearchTestCase
import java.util.concurrent.ExecutorService
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit

/** Tests that [IndexManagementSecurityContext] and [withClosableContext] leave each thread with its own context. */
@ThreadLeakScope(ThreadLeakScope.Scope.NONE)
class IndexManagementSecurityContextTests : OpenSearchTestCase() {
    private val marker = "test-marker"
    private lateinit var threadContext: ThreadContext
    private lateinit var worker: ExecutorService
    private lateinit var other: ExecutorService

    override fun setUp() {
        super.setUp()
        threadContext = ThreadContext(Settings.EMPTY)
        worker = Executors.newSingleThreadExecutor()
        other = Executors.newSingleThreadExecutor()
    }

    override fun tearDown() {
        worker.shutdownNow()
        other.shutdownNow()
        worker.awaitTermination(10, TimeUnit.SECONDS)
        other.awaitTermination(10, TimeUnit.SECONDS)
        super.tearDown()
    }

    /** Checks that the roles stay injected across a resume. */
    fun `test the roles stay injected after the coroutine resumes on a worker`() {
        val element = context("job", "role_a")

        val seen =
            runBlocking(worker.asCoroutineDispatcher()) {
                withClosableContext(element) {
                    val beforeSuspension = injectedRoles()
                    delay(10)
                    listOf(beforeSuspension, injectedRoles())
                }
            }

        assertEquals(listOf("plugin|role_a", "plugin|role_a"), seen)
    }

    fun `test the worker keeps its own context once the coroutine leaves it`() {
        worker.submit { threadContext.putHeader(marker, "worker") }.get(10, TimeUnit.SECONDS)
        threadContext.putHeader(marker, "creator")
        val element = context("job", "role_a")

        runBlocking(worker.asCoroutineDispatcher()) {
            withClosableContext(element) {
                delay(10)
            }
        }

        val workerState =
            worker.submit<List<Any?>> { listOf(threadContext.getHeader(marker), injectedRoles(), internalRequest()) }
                .get(10, TimeUnit.SECONDS)
        assertEquals("the worker's own header, and nothing injected", listOf("worker", null, null), workerState)
        assertEquals("the creating thread is not changed", "creator", threadContext.getHeader(marker))
        assertNull(injectedRoles())
    }

    fun `test the caller's context is back after the block resumes on another thread`() {
        val element = context("job", "role_a")

        val seen =
            runBlocking(worker.asCoroutineDispatcher()) {
                val entryThread = Thread.currentThread()
                val inBlock =
                    withClosableContext(element) {
                        withContext(other.asCoroutineDispatcher()) { delay(10) }
                        delay(10)
                        listOf(injectedRoles(), Thread.currentThread() !== entryThread)
                    }
                inBlock + listOf(injectedRoles(), internalRequest())
            }

        // The block ends on the worker it entered on, after a hop to the other dispatcher.
        assertEquals(listOf("plugin|role_a", false, null, null), seen)
    }

    fun `test the caller's context is back when the block ends on a different thread from entry`() {
        val element = context("job", "role_a")
        val entryThread = Thread.currentThread()

        val seen =
            runBlocking(Dispatchers.Unconfined) {
                withClosableContext(element) {
                    // Unconfined resumes on the thread that completes the delay, which is the worker.
                    withContext(worker.asCoroutineDispatcher()) { delay(10) }
                    assertEquals("plugin|role_a", injectedRoles())
                }
                listOf(Thread.currentThread() !== entryThread, injectedRoles())
            }

        assertEquals("the caller continues on another thread, without the injected roles", listOf(true, null), seen)
        assertNull("the entry thread has no injected roles", injectedRoles())
    }

    fun `test the caller's context is back when the block throws after a hop`() {
        val element = context("job", "role_a")

        val seen =
            runBlocking(worker.asCoroutineDispatcher()) {
                try {
                    withClosableContext(element) {
                        withContext(other.asCoroutineDispatcher()) { delay(10) }
                        throw IllegalStateException("job failed")
                    }
                } catch (e: IllegalStateException) {
                    listOf(e.message, injectedRoles(), internalRequest())
                }
            }

        assertEquals(listOf("job failed", null, null), seen)
    }

    fun `test the caller's context is back when the block is cancelled after a hop`() {
        val element = context("job", "role_a")

        val seen =
            runBlocking(worker.asCoroutineDispatcher()) {
                val afterCancel = mutableListOf<Any?>()
                val inBlock = CompletableDeferred<Unit>()
                val job =
                    launch {
                        try {
                            withClosableContext(element) {
                                withContext(other.asCoroutineDispatcher()) { delay(10) }
                                inBlock.complete(Unit)
                                delay(10_000)
                            }
                        } catch (e: CancellationException) {
                            afterCancel.add(injectedRoles())
                            afterCancel.add(internalRequest())
                        }
                    }
                inBlock.await()
                job.cancelAndJoin()
                afterCancel + listOf(injectedRoles())
            }

        assertEquals(listOf(null, null, null), seen)
    }

    fun `test a nested block gives the outer block its own roles back`() {
        val outer = context("outer", "role_outer")

        val seen =
            runBlocking(worker.asCoroutineDispatcher()) {
                val inOuter =
                    withClosableContext(outer) {
                        val roles = mutableListOf(injectedRoles())
                        withClosableContext(context("inner", "role_inner")) {
                            withContext(other.asCoroutineDispatcher()) { delay(10) }
                        }
                        roles.add(injectedRoles())
                        withContext(other.asCoroutineDispatcher()) { delay(10) }
                        roles.add(injectedRoles())
                        roles
                    }
                inOuter + listOf(injectedRoles(), internalRequest())
            }

        assertEquals(listOf("plugin|role_outer", "plugin|role_outer", "plugin|role_outer", null, null), seen)
    }

    fun `test a nested block that resumes on another thread gives the outer block its own roles there`() {
        val outer = context("outer", "role_outer")

        val seen =
            runBlocking(Dispatchers.Unconfined) {
                val inOuter =
                    withClosableContext(outer) {
                        withClosableContext(context("inner", "role_inner")) {
                            // Unconfined resumes the rest of the block on the worker that completes the delay.
                            withContext(worker.asCoroutineDispatcher()) { delay(10) }
                            assertEquals("plugin|role_inner", injectedRoles())
                        }
                        listOf(Thread.currentThread().name.contains("pool"), injectedRoles())
                    }
                inOuter + listOf(injectedRoles())
            }

        assertEquals("the outer block runs on the worker with its own roles", listOf(true, "plugin|role_outer", null), seen)
    }

    fun `test the same element applied twice on one thread leaves the caller without injected roles`() {
        val element = context("job", "role_a")

        val seen =
            runBlocking(worker.asCoroutineDispatcher()) {
                val inBlock =
                    withClosableContext(element) {
                        // A child context that still holds the element applies it a second time on this thread.
                        withContext(CoroutineName("child")) { injectedRoles() }
                    }
                listOf(inBlock, injectedRoles(), internalRequest())
            }

        assertEquals(listOf("plugin|role_a", null, null), seen)
        val workerState = worker.submit<List<Any?>> { listOf(injectedRoles(), internalRequest()) }.get(10, TimeUnit.SECONDS)
        assertEquals("the worker has nothing injected afterwards", listOf(null, null), workerState)
    }

    private fun context(id: String, role: String) =
        IndexManagementSecurityContext(id, Settings.EMPTY, threadContext, User("owner", listOf("backend_a"), listOf(role), listOf()))

    private fun internalRequest(): Boolean? = threadContext.getTransient(INTERNAL_REQUEST)

    private fun injectedRoles(): String? = threadContext.getTransient(ConfigConstants.OPENSEARCH_SECURITY_INJECTED_ROLES)
}
