@file:OptIn(ExperimentalCoroutinesApi::class)

package io.github.trysac.kotlin_sse_resume_client

import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.test.TestScope
import kotlinx.coroutines.test.runTest
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import java.io.IOException
import kotlin.random.Random
import kotlin.time.Duration
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds

/**
 * Tests of [SseClient] reconnection: backoff and jitter, server `retry`, `Last-Event-ID`,
 * attempt reset and id de-duplication.
 */
class SseClientTest {
    private val request = SseRequest(url = "http://127.0.0.1:7/stream")
    private val failedConnections = 4
    private val retryWait = 500.milliseconds
    private val resetWait = 200.milliseconds
    private val cappedBackoffTotal = 800.milliseconds
    private val jitteredBackoffLimit = 1200.milliseconds

    @Test
    fun eventsFlowIsColdAndOpensTheStreamOncePerCollection() =
        runTest {
            val transport =
                FakeTransport(
                    listOf(
                        ScriptedConnection(chunks = listOf("data: a\n\n".encodeToByteArray())),
                        ScriptedConnection(chunks = listOf("data: b\n\n".encodeToByteArray())),
                    ),
                )
            val stream: Flow<SseEvent> = SseClient(transport).events(request)
            assertTrue(transport.requests.isEmpty())
            assertEquals(listOf("a"), stream.toList().map { it.data })
            assertEquals(listOf("b"), stream.toList().map { it.data })
            assertEquals(listOf(request, request), transport.requests)
            assertEquals(0, transport.activeCollectors)
        }

    @Test
    fun sendsLastEventIdWhenReconnectingAfterACut() =
        runTest {
            val transport =
                FakeTransport(
                    listOf(
                        cutConnection("id: 1\ndata: a\n\n", "id: 2\ndata: b"),
                        ScriptedConnection(chunks = listOf("id: 2\ndata: b\n\n".encodeToByteArray())),
                    ),
                )
            val events = SseClient(transport, quickOptions(), FixedRandom(0.0)).events(request).toList()
            assertEquals(listOf("a", "b"), events.map { it.data })
            assertEquals(listOf(null, "1"), transport.lastEventIds)
        }

    @Test
    fun serverRetrySetsTheBackoffBase() =
        runTest {
            val transport =
                FakeTransport(
                    listOf(
                        cutConnection("retry: 500\nid: 1\ndata: a\n\n", "id: 2\ndata: b"),
                        ScriptedConnection(chunks = listOf("id: 2\ndata: b\n\n".encodeToByteArray())),
                    ),
                )
            val options =
                SseOptions(
                    maxEventBytes = SseOptions.DEFAULT_MAX_EVENT_BYTES,
                    idleTimeout = 5.seconds,
                    maxAttempts = 1,
                    baseDelay = 60.seconds,
                    maxDelay = 60.seconds,
                )
            val startedAt = testScheduler.currentTime
            val events = SseClient(transport, options, FixedRandom(0.0)).events(request).toList()
            val elapsed = (testScheduler.currentTime - startedAt).milliseconds
            assertEquals(listOf("a", "b"), events.map { it.data })
            assertEquals(listOf(null, "1"), transport.lastEventIds)
            assertEquals(retryWait, elapsed)
        }

    @Test
    fun dropsEventsWhoseIdWasAlreadyPassedOn() =
        runTest {
            val delivered = "id: 1\ndata: a\n\nid: 2\ndata: b\n\n"
            val transport =
                FakeTransport(
                    listOf(
                        cutConnection(delivered, "id: 3\ndata: c"),
                        ScriptedConnection(
                            chunks = listOf((delivered + "id: 3\ndata: c\n\n").encodeToByteArray()),
                        ),
                    ),
                )
            val events = SseClient(transport, quickOptions(), FixedRandom(0.0)).events(request).toList()
            assertEquals(listOf("a", "b", "c"), events.map { it.data })
            assertEquals(listOf(null, "2"), transport.lastEventIds)
        }

    @Test
    fun attemptCounterResetsAfterEveryDeliveredEvent() =
        runTest {
            val transport =
                FakeTransport(
                    listOf(
                        cutConnection("id: 1\ndata: a\n\n", "id: 2\ndata: b"),
                        cutConnection("id: 2\ndata: b\n\n", "id: 3\ndata: c"),
                        ScriptedConnection(chunks = listOf("id: 3\ndata: c\n\n".encodeToByteArray())),
                    ),
                )
            val options =
                SseOptions(
                    maxEventBytes = SseOptions.DEFAULT_MAX_EVENT_BYTES,
                    idleTimeout = 5.seconds,
                    maxAttempts = 1,
                    baseDelay = 100.milliseconds,
                    maxDelay = 10.seconds,
                )
            val startedAt = testScheduler.currentTime
            val events = SseClient(transport, options, FixedRandom(0.0)).events(request).toList()
            val elapsed = (testScheduler.currentTime - startedAt).milliseconds
            assertEquals(listOf("a", "b", "c"), events.map { it.data })
            assertEquals(resetWait, elapsed)
        }

    @Test
    fun backoffGrowsExponentiallyAndIsCappedByMaxDelay() =
        runTest {
            val elapsed = backoffElapsed(FixedRandom(0.0))
            assertEquals(cappedBackoffTotal, elapsed)
        }

    @Test
    fun jitterIsTakenFromTheInjectedRandom() =
        runTest {
            val plain = backoffElapsed(FixedRandom(0.0))
            val jittered = backoffElapsed(FixedRandom(1.0))
            assertTrue(jittered > plain)
            assertTrue(jittered <= jitteredBackoffLimit)
        }

    private suspend fun TestScope.backoffElapsed(random: Random): Duration {
        val transport =
            FakeTransport(
                List(failedConnections) { ScriptedConnection(failure = IOException("cut")) } +
                    ScriptedConnection(chunks = listOf("id: 9\ndata: done\n\n".encodeToByteArray())),
            )
        val startedAt = testScheduler.currentTime
        SseClient(transport, backoffOptions(), random).events(request).toList()
        val elapsed = testScheduler.currentTime - startedAt
        return elapsed.milliseconds
    }

    private fun cutConnection(
        delivered: String,
        trailing: String,
    ): ScriptedConnection =
        ScriptedConnection(
            chunks = listOf((delivered + trailing).encodeToByteArray()),
            cutAfterBytes = delivered.length,
        )

    private fun quickOptions(): SseOptions =
        SseOptions(
            maxEventBytes = SseOptions.DEFAULT_MAX_EVENT_BYTES,
            idleTimeout = 5.seconds,
            maxAttempts = 2,
            baseDelay = 1.milliseconds,
            maxDelay = 2.milliseconds,
        )

    private fun backoffOptions(): SseOptions =
        SseOptions(
            maxEventBytes = SseOptions.DEFAULT_MAX_EVENT_BYTES,
            idleTimeout = 5.seconds,
            maxAttempts = 5,
            baseDelay = 100.milliseconds,
            maxDelay = 250.milliseconds,
        )

    private class FixedRandom(
        private val value: Double,
    ) : Random() {
        override fun nextDouble(): Double = value

        override fun nextLong(until: Long): Long = (value * (until - 1)).toLong()

        override fun nextBits(bitCount: Int): Int = value.toInt()
    }
}
