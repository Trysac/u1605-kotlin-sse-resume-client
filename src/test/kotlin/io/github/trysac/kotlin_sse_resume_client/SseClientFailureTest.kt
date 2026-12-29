@file:OptIn(ExperimentalCoroutinesApi::class)

package io.github.trysac.kotlin_sse_resume_client

import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.job
import kotlinx.coroutines.launch
import kotlinx.coroutines.test.advanceTimeBy
import kotlinx.coroutines.test.runCurrent
import kotlinx.coroutines.test.runTest
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import java.io.IOException
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.minutes
import kotlin.time.Duration.Companion.seconds

/**
 * Failure paths of [SseClient]: the two non-resumable cuts, the byte limit of one event, the
 * silence limit and the cancellation of the collector.
 */
class SseClientFailureTest {
    private val request = SseRequest(url = "http://127.0.0.1/v1/stream")

    @Test
    fun cutAfterDeliveringAnEventWithoutIdFails() =
        runTest {
            val delivered = utf8("data: first\n\n")
            val transport =
                FakeTransport(
                    listOf(
                        ScriptedConnection(
                            chunks = listOf(delivered, utf8("data: second")),
                            cutAfterBytes = delivered.size + 1,
                        ),
                    ),
                )
            val seen = mutableListOf<SseEvent>()
            val error =
                failureOfType<ResumeNotSupportedException> {
                    SseClient(transport).events(request).toList(seen)
                }
            assertEquals(
                "stream was cut after events were delivered but no event id is known; " +
                    "the server cannot resume and continuity would have to be invented",
                error.message,
            )
            assertEquals(listOf("first"), seen.map { it.data })
            assertEquals(listOf<String?>(null), transport.lastEventIds)
        }

    @Test
    fun firstEventWithoutIdAfterReconnectionFails() =
        runTest {
            val first = utf8("id: 7\ndata: first\n\n")
            val transport =
                FakeTransport(
                    listOf(
                        ScriptedConnection(
                            chunks = listOf(first, utf8("data: tail")),
                            cutAfterBytes = first.size + 1,
                        ),
                        ScriptedConnection(chunks = listOf(utf8("data: second\n\n"))),
                    ),
                )
            val seen = mutableListOf<SseEvent>()
            val error =
                failureOfType<ResumeNotSupportedException> {
                    SseClient(transport).events(request).toList(seen)
                }
            assertEquals(
                "the first event after reconnection has no id; " +
                    "the server does not confirm resumption and continuity would have to be invented",
                error.message,
            )
            assertEquals(listOf("first"), seen.map { it.data })
            assertEquals(listOf<String?>(null, "7"), transport.lastEventIds)
        }

    @Test
    fun anEventAboveTheByteLimitFailsWithoutReconnecting() =
        runTest {
            val payload = "x".repeat(40)
            val transport = FakeTransport(listOf(ScriptedConnection(chunks = listOf(utf8("data: $payload\n\n")))))
            val options = SseOptions(maxEventBytes = 8)
            val error =
                failureOfType<EventTooLargeException> {
                    SseClient(transport, options).events(request).toList()
                }
            assertEquals(8, error.maxEventBytes)
            assertEquals(1, transport.requests.size)
        }

    @Test
    fun silenceLongerThanIdleTimeoutReconnectsUpToMaxAttempts() =
        runTest {
            val repeating = utf8("id: 1\ndata: one\n\n")
            val transport =
                FakeTransport(
                    List(3) { ScriptedConnection(chunks = listOf(repeating), hangAfterChunks = true) },
                )
            val options =
                SseOptions(
                    idleTimeout = 1.seconds,
                    maxAttempts = 2,
                    baseDelay = 10.milliseconds,
                    maxDelay = 20.milliseconds,
                )
            val seen = mutableListOf<SseEvent>()
            failureOfType<kotlinx.coroutines.TimeoutCancellationException> {
                SseClient(transport, options).events(request).toList(seen)
            }
            assertEquals(listOf("one"), seen.map { it.data })
            assertEquals(3, transport.requests.size)
            assertEquals(listOf<String?>(null, "1", "1"), transport.lastEventIds)
            assertTrue(
                testScheduler.currentTime >= 3_000L,
                "every silent connection must be waited out, was ${testScheduler.currentTime} ms",
            )
        }

    @Test
    fun aCutWithNoAttemptsLeftPropagatesTheCauseOfTheCut() =
        runTest {
            val transport = FakeTransport(listOf(ScriptedConnection(failure = IOException("connect refused"))))
            val options = SseOptions(maxAttempts = 0)
            val error =
                failureOfType<IOException> {
                    SseClient(transport, options).events(request).toList()
                }
            assertEquals("connect refused", error.message)
            assertEquals(1, transport.requests.size)
        }

    @Test
    fun cancellingTheCollectorClosesTheConnectionAndLeavesNoLiveCoroutine() =
        runTest {
            val transport =
                FakeTransport(
                    listOf(ScriptedConnection(chunks = listOf(utf8("id: 1\ndata: one\n\n")), hangAfterChunks = true)),
                )
            val options = SseOptions(idleTimeout = 10.minutes)
            val seen = mutableListOf<SseEvent>()
            val before = coroutineContext.job.children.count()
            val job = launch { SseClient(transport, options).events(request).toList(seen) }
            runCurrent()
            assertEquals(1, transport.activeCollectors)
            assertEquals(listOf("one"), seen.map { it.data })
            job.cancelAndJoin()
            runCurrent()
            assertEquals(0, transport.activeCollectors)
            assertEquals(before, coroutineContext.job.children.count())
        }

    @Test
    fun cancellingDuringTheBackoffWaitLeavesNoLiveCoroutine() =
        runTest {
            val transport =
                FakeTransport(
                    listOf(ScriptedConnection(chunks = listOf(utf8("id: 1\ndata: one\n\n")), cutAfterBytes = 4)),
                )
            val options = SseOptions(idleTimeout = 1.minutes, baseDelay = 5.seconds, maxDelay = 5.seconds)
            val before = coroutineContext.job.children.count()
            val job = launch { SseClient(transport, options).events(request).toList() }
            runCurrent()
            assertEquals(0, transport.activeCollectors)
            job.cancelAndJoin()
            advanceTimeBy(10_000L)
            assertEquals(1, transport.requests.size)
            assertEquals(before, coroutineContext.job.children.count())
        }

    /**
     * Runs [block] and returns the failure it ended with after checking its type.
     *
     * @throws AssertionError when [block] completed or ended with another failure
     */
    private suspend inline fun <reified T : Throwable> failureOfType(block: suspend () -> Unit): T {
        val error = runCatching { block() }.exceptionOrNull()
        if (error !is T) {
            throw AssertionError("expected ${T::class.simpleName} but the flow ended with $error")
        }
        return error
    }

    private fun utf8(text: String): ByteArray = text.toByteArray(Charsets.UTF_8)
}
