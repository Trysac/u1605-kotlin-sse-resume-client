package io.github.trysac.kotlin_sse_resume_client

import io.ktor.client.HttpClient
import io.ktor.client.engine.cio.CIO
import kotlinx.coroutines.flow.onEach
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import java.net.InetAddress
import java.net.ServerSocket
import java.net.Socket
import java.net.SocketException
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import kotlin.concurrent.thread
import kotlin.time.Duration.Companion.milliseconds

/** The client against an HTTP server on a loopback socket that really cuts its answers. */
class RealServerResumeTest {
    @Test
    fun aRealServerThatResumesGivesTheWholeAnswerOnce() {
        val server =
            LoopbackServer { lastEventId ->
                if (lastEventId == null) {
                    Answer("id: 1\ndata: one\n\nid: 2\ndata: two\n\ndata: thr", Ending.CUT_WHEN_TOLD)
                } else {
                    Answer("id: 2\ndata: two\n\nid: 3\ndata: three\n\n", Ending.COMPLETE)
                }
            }
        server.use {
            assertEquals(listOf("one", "two", "three"), collect(server, cutAfterId = "2").map { it.data })
            assertEquals(listOf<String?>(null, "2"), server.lastEventIds.toList())
        }
    }

    @Test
    fun aRealServerThatCannotResumeEndsTheFlow() {
        val server =
            LoopbackServer { lastEventId ->
                if (lastEventId == null) {
                    Answer("id: 7\ndata: first\n\ndata: ta", Ending.CUT_WHEN_TOLD)
                } else {
                    Answer("data: starts again\n\n", Ending.COMPLETE)
                }
            }
        server.use {
            val seen = mutableListOf<SseEvent>()
            assertThrows<ResumeNotSupportedException> { collect(server, cutAfterId = "7", seen) }
            assertEquals(listOf("first"), seen.map { it.data })
            assertEquals(listOf<String?>(null, "7"), server.lastEventIds.toList())
        }
    }

    @Test
    fun aCutRightAfterTheDataIsNeverTakenForTheEnd() {
        repeat(IMMEDIATE_CUTS) {
            val connections = CopyOnWriteArrayList<String?>()
            val server =
                LoopbackServer { lastEventId ->
                    connections.add(lastEventId)
                    val rest = if (lastEventId == null) "id: 1\ndata: one\n\nid: 2\ndata: two\n\n" else ""
                    if (connections.size == 1) {
                        Answer(rest + "data: thr", Ending.CUT_AT_ONCE)
                    } else {
                        Answer(rest + "id: 3\ndata: three\n\n", Ending.COMPLETE)
                    }
                }
            server.use {
                assertEquals(listOf("one", "two", "three"), collect(server).map { it.data })
            }
        }
    }

    private fun collect(
        server: LoopbackServer,
        cutAfterId: String? = null,
        seen: MutableList<SseEvent> = mutableListOf(),
    ): List<SseEvent> {
        val options = SseOptions(baseDelay = 1.milliseconds, maxDelay = 2.milliseconds)
        HttpClient(CIO).use { http ->
            runBlocking {
                SseClient(KtorSseTransport(http), options)
                    .events(SseRequest(server.url))
                    .onEach { event -> if (event.id == cutAfterId) server.cutNow() }
                    .toList(seen)
            }
        }
        return seen
    }

    private companion object {
        /** The engine may report the cut before or after the data, so one try proves little. */
        private const val IMMEDIATE_CUTS = 20
    }
}

/** How the server ends an answer. */
private enum class Ending {
    /** With the last chunk of the protocol. */
    COMPLETE,

    /** The socket closes right after the data. */
    CUT_AT_ONCE,

    /** The socket closes once [LoopbackServer.cutNow] is called. */
    CUT_WHEN_TOLD,
}

/** One answer of the server. */
private data class Answer(
    val body: String,
    val ending: Ending,
)

/** Serves connections on 127.0.0.1; [answerTo] gets the `Last-Event-ID` header of each one. */
private class LoopbackServer(
    private val answerTo: (lastEventId: String?) -> Answer,
) : AutoCloseable {
    private val cut = CountDownLatch(1)
    private val listener = ServerSocket(0, BACKLOG, InetAddress.getLoopbackAddress())

    val url: String = "http://127.0.0.1:${listener.localPort}/stream"
    val lastEventIds = CopyOnWriteArrayList<String?>()
    private val worker = thread(isDaemon = true) { acceptUntilClosed() }

    private fun acceptUntilClosed() {
        try {
            while (true) {
                listener.accept().use(::serve)
            }
        } catch (closed: SocketException) {
            check(listener.isClosed) { "the server stopped early: ${closed.message}" }
        }
    }

    private fun serve(socket: Socket) {
        val head =
            socket
                .getInputStream()
                .bufferedReader()
                .lineSequence()
                .takeWhile { it.isNotEmpty() }
                .toList()
        val sent = head.firstOrNull { it.startsWith("Last-Event-ID:", ignoreCase = true) }
        val lastEventId = sent?.substringAfter(':')?.trim()
        lastEventIds.add(lastEventId)
        val answer = answerTo(lastEventId)
        val end = if (answer.ending == Ending.COMPLETE) "0\r\n\r\n" else ""
        val response =
            "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\n" +
                "Connection: close\r\n\r\n${answer.body.length.toString(HEX)}\r\n${answer.body}\r\n$end"
        socket.getOutputStream().write(response.toByteArray())
        socket.getOutputStream().flush()
        if (answer.ending == Ending.CUT_WHEN_TOLD) {
            check(cut.await(WAIT_SECONDS, TimeUnit.SECONDS)) { "the client never saw the event before the cut" }
        }
    }

    /** Closes the socket of an unfinished answer; the client calls it once it has the event. */
    fun cutNow() {
        cut.countDown()
    }

    override fun close() {
        listener.close()
        worker.join(TimeUnit.SECONDS.toMillis(WAIT_SECONDS))
    }

    private companion object {
        private const val HEX = 16
        private const val BACKLOG = 4
        private const val WAIT_SECONDS = 5L
    }
}
