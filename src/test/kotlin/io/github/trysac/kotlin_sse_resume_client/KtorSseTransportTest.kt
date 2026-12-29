@file:OptIn(ExperimentalCoroutinesApi::class)

package io.github.trysac.kotlin_sse_resume_client

import io.ktor.client.HttpClient
import io.ktor.client.engine.mock.MockEngine
import io.ktor.client.engine.mock.respond
import io.ktor.http.Headers
import io.ktor.http.HttpMethod
import io.ktor.http.HttpStatusCode
import io.ktor.http.content.OutgoingContent
import io.ktor.http.content.TextContent
import io.ktor.utils.io.ByteChannel
import io.ktor.utils.io.cancel
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.test.TestScope
import kotlinx.coroutines.test.runCurrent
import kotlinx.coroutines.test.runTest
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeoutOrNull
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNotNull
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import java.io.IOException
import java.nio.charset.StandardCharsets

/**
 * Tests of [KtorSseTransport] against the Ktor MockEngine: the stream is read chunk by chunk,
 * `Last-Event-ID` is sent on reconnection, a cut fails with an `IOException` and cancelling the
 * collector closes the connection. No network access is used.
 */
class KtorSseTransportTest {
    /** The body is read in chunks of at most the transport buffer, and nothing is lost. */
    @Test
    fun streamsTheBodyInChunks() =
        runTest {
            val client = HttpClient(MockEngine { respond(LARGE_BODY) })
            client.use { httpClient ->
                val chunks = KtorSseTransport(httpClient).open(SseRequest(STREAM_URL), null).toList()
                assertTrue(chunks.isNotEmpty(), "the stream must emit at least one chunk")
                assertTrue(chunks.all { it.isNotEmpty() }, "an empty chunk must not be emitted")
                assertTrue(chunks.all { it.size <= CHUNK_BYTES }, "chunks stay within the buffer")
                assertTrue(chunks.size > 1, "a body larger than the buffer must be split")
                val joined = chunks.reduce { left, right -> left + right }
                assertEquals(LARGE_BODY, joined.toString(StandardCharsets.UTF_8))
            }
        }

    /** A short body is emitted as it arrives and the flow completes when the server closes. */
    @Test
    fun emitsTheWholeBodyAndCompletes() =
        runTest {
            val client = HttpClient(MockEngine { respond(BODY) })
            client.use { httpClient ->
                val chunks = KtorSseTransport(httpClient).open(SseRequest(STREAM_URL), null).toList()
                val joined = chunks.fold(ByteArray(0)) { left, right -> left + right }
                assertEquals(BODY, joined.toString(StandardCharsets.UTF_8))
            }
        }

    /**
     * An error answer is not a stream: it fails with its status, and the client sends no retry.
     *
     * Real time on purpose: Ktor answers on its own threads, so virtual time would jump to the
     * silence limit first.
     */
    @Test
    fun anErrorStatusFailsWithoutARetry() =
        runBlocking {
            var requests = 0
            val client =
                HttpClient(
                    MockEngine {
                        requests++
                        respond("data: busy\n\n", HttpStatusCode.ServiceUnavailable)
                    },
                )
            client.use { httpClient ->
                val received = mutableListOf<SseEvent>()
                val failure =
                    runCatching {
                        SseClient(KtorSseTransport(httpClient))
                            .events(SseRequest(STREAM_URL))
                            .toList(received)
                    }.exceptionOrNull()
                assertTrue(failure is IllegalStateException, "unexpected failure: $failure")
                assertEquals("the server answered HTTP 503 instead of a stream", failure?.message)
                assertTrue(received.isEmpty(), "the error body must not be parsed as events")
            }
            assertEquals(1, requests)
        }

    /** The resume id is sent as `Last-Event-ID` next to the headers of the request. */
    @Test
    fun sendsLastEventIdAndRequestHeaders() =
        runTest {
            var sent: Headers? = null
            val client =
                HttpClient(
                    MockEngine {
                        sent = it.headers
                        respond(BODY)
                    },
                )
            client.use { httpClient ->
                val request =
                    SseRequest(
                        url = STREAM_URL,
                        headers = mapOf("Accept" to "text/event-stream"),
                    )
                KtorSseTransport(httpClient).open(request, "42").toList()
            }
            val headers = requireNotNull(sent) { "no request was sent" }
            assertEquals("42", headers["Last-Event-ID"])
            assertEquals("text/event-stream", headers["Accept"])
        }

    /** Without a last id no `Last-Event-ID` header is sent at all. */
    @Test
    fun sendsNoLastEventIdOnTheFirstConnection() =
        runTest {
            var sent: Headers? = null
            val client =
                HttpClient(
                    MockEngine {
                        sent = it.headers
                        respond(BODY)
                    },
                )
            client.use { httpClient ->
                KtorSseTransport(httpClient).open(SseRequest(STREAM_URL), null).toList()
            }
            val headers = requireNotNull(sent) { "no request was sent" }
            assertNull(headers["Last-Event-ID"])
        }

    /** The method of the request is used and its body is attached. */
    @Test
    fun sendsTheMethodAndTheBody() =
        runTest {
            var method: HttpMethod? = null
            var body: OutgoingContent? = null
            val client =
                HttpClient(
                    MockEngine {
                        method = it.method
                        body = it.body
                        respond(BODY)
                    },
                )
            client.use { httpClient ->
                val request = SseRequest(url = STREAM_URL, method = "POST", body = "query=demo")
                KtorSseTransport(httpClient).open(request, null).toList()
            }
            assertEquals(HttpMethod.Post, method)
            val content = requireNotNull(body) { "the request body is missing" }
            assertTrue(content is TextContent, "the request body was dropped")
        }

    /** Building the flow sends nothing: the request is opened only when the flow is collected. */
    @Test
    fun theFlowIsCold() =
        runTest {
            var opened = 0
            val client =
                HttpClient(
                    MockEngine {
                        opened += 1
                        respond(BODY)
                    },
                )
            client.use { httpClient ->
                val stream = KtorSseTransport(httpClient).open(SseRequest(STREAM_URL), null)
                assertEquals(0, opened, "building the flow must not open a connection")
                stream.toList()
                assertEquals(1, opened, "collecting the flow must open exactly one connection")
            }
        }

    /** A cut before the first read looks like the end of the body; it must not pass for one. */
    @Test
    fun aBodyClosedByAnErrorBeforeTheFirstReadIsACut() =
        runTest {
            val body = ByteChannel().apply { cancel(IOException("connection reset")) }
            val failure = runCatching { body.chunks().toList() }.exceptionOrNull()
            assertTrue(failure is IOException, "a cut must fail with an IOException: $failure")
        }

    /** A connection that fails while it is opened surfaces an `IOException`. */
    @Test
    fun aCutConnectionSurfacesAnIoException() =
        runTest {
            val client = HttpClient(MockEngine { throw IOException("connection reset") })
            client.use { httpClient ->
                val stream = KtorSseTransport(httpClient).open(SseRequest(STREAM_URL), null)
                val thrown = runCatching { stream.toList() }.exceptionOrNull()
                assertNotNull(thrown, "a cut connection must fail the flow")
                val error = requireNotNull(thrown)
                val isCut = error is IOException || error.cause is IOException
                assertTrue(isCut, "expected an IOException but got $error")
            }
        }

    /** Cancelling the collector closes the open connection and leaves no live coroutine. */
    @Test
    fun cancellingTheCollectorClosesTheConnection() =
        runTest {
            var opened = 0
            val connectionOpen = CompletableDeferred<Unit>()
            val connectionClosed = CompletableDeferred<Unit>()
            val client =
                HttpClient(
                    MockEngine {
                        opened += 1
                        connectionOpen.complete(Unit)
                        try {
                            awaitCancellation()
                        } finally {
                            connectionClosed.complete(Unit)
                        }
                    },
                )
            client.use { httpClient ->
                val stream = KtorSseTransport(httpClient).open(SseRequest(STREAM_URL), null)
                val collector = launch(start = CoroutineStart.UNDISPATCHED) { stream.collect { } }
                awaitConnectionOpen(connectionOpen)
                assertEquals(1, opened, "collecting the flow must open exactly one connection")
                collector.cancelAndJoin()
                awaitConnectionClosed(connectionClosed)
                assertTrue(
                    connectionClosed.isCompleted,
                    "cancelling the collector must close the connection",
                )
            }
        }

    /**
     * Waits until the mock engine reports that the connection is open.
     *
     * The collector runs on the virtual scheduler of [runTest], while the Ktor client may continue
     * its request on a real thread, so the wait alternates between pumping the scheduler and
     * giving the real threads their chance, and stops as soon as the connection is open.
     */
    private suspend fun TestScope.awaitConnectionOpen(open: CompletableDeferred<Unit>) {
        repeat(OPEN_WAIT_ROUNDS) {
            if (open.isCompleted) {
                return
            }
            runCurrent()
            withContext(Dispatchers.Default) {
                withTimeoutOrNull(OPEN_WAIT_MILLIS) { open.await() }
            }
        }
    }

    /**
     * Waits until the mock engine reports that the connection is closed after the cancellation.
     *
     * The cleanup of a cancelled Ktor request runs on the client's own threads, so this mirrors
     * [awaitConnectionOpen]: it pumps the virtual scheduler while giving the real threads their
     * chance, and stops as soon as the connection is closed.
     */
    private suspend fun TestScope.awaitConnectionClosed(closed: CompletableDeferred<Unit>) {
        repeat(OPEN_WAIT_ROUNDS) {
            if (closed.isCompleted) {
                return
            }
            runCurrent()
            withContext(Dispatchers.Default) {
                withTimeoutOrNull(OPEN_WAIT_MILLIS) { closed.await() }
            }
        }
    }
}

/** Address of the streaming endpoint; the mock engine answers it without any network access. */
private const val STREAM_URL: String = "http://127.0.0.1/stream"

/** A small server-sent events body. */
private const val BODY: String = "id: 1\nevent: message\ndata: hello\n\ndata: world\n\n"

/** A body far larger than the read buffer of the transport. */
private val LARGE_BODY: String = (1..2_000).joinToString(separator = "") { "data: $it\n\n" }

/** Size, in bytes, of the buffer [KtorSseTransport] reads the body into. */
private const val CHUNK_BYTES: Int = 8 * 1024

/** How many times the cancellation test pumps the scheduler while it waits for the connection. */
private const val OPEN_WAIT_ROUNDS: Int = 20

/** How long, in milliseconds of real time, each round of that wait gives the Ktor client. */
private const val OPEN_WAIT_MILLIS: Long = 50L
