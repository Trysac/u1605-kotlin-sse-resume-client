package io.github.trysac.kotlin_sse_resume_client

import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.FlowCollector
import kotlinx.coroutines.flow.flow
import java.io.IOException
import java.util.concurrent.atomic.AtomicInteger

/**
 * One scripted server connection replayed by [FakeTransport].
 *
 * @param chunks raw body chunks the server sends, each delivered as its own emission
 * @param cutAfterBytes cut the connection after this many body bytes and fail with an
 *   [IOException]; `null` keeps the whole body
 * @param failure failure thrown instead of streaming anything, for example on connect
 * @param delayBeforeChunksMillis virtual-time delay before the first chunk, used by the idle
 *   timeout tests
 * @param delayBetweenChunksMillis virtual-time delay between two chunks
 * @param hangAfterChunks keeps the connection open after the scripted chunks without sending
 *   anything more, simulating a silent server that never closes
 */
public class ScriptedConnection(
    /** Raw body chunks the server sends, each delivered as its own emission. */
    public val chunks: List<ByteArray> = emptyList(),
    /** Cut the connection after this many body bytes and fail with an [IOException]. */
    public val cutAfterBytes: Int? = null,
    /** Failure thrown instead of streaming anything, for example an [IOException] on connect. */
    public val failure: IOException? = null,
    /** Virtual-time delay before the first chunk. */
    public val delayBeforeChunksMillis: Long = 0L,
    /** Virtual-time delay between two chunks. */
    public val delayBetweenChunksMillis: Long = 0L,
    /** Keeps the connection open after the scripted chunks without sending anything more. */
    public val hangAfterChunks: Boolean = false,
)

/**
 * A [SseTransport] that replays scripted connections and records every request it received.
 *
 * Each collection of the returned flow pops the next scripted connection, emits its chunks, and
 * applies the scripted cut or failure; the transport tracks its collectors so a test can prove
 * that a cancelled stream really stopped. The scripted list is consumed in order and asking for
 * more connections than scripted fails loudly instead of inventing data.
 */
public class FakeTransport(
    connections: List<ScriptedConnection>,
) : SseTransport {
    private val remaining = ArrayDeque(connections)
    private val recordedRequests = mutableListOf<SseRequest>()
    private val recordedLastEventIds = mutableListOf<String?>()
    private val active = AtomicInteger()

    /** Every request the transport was asked to open, in order. */
    public val requests: List<SseRequest>
        get() = recordedRequests

    /** The `Last-Event-ID` sent on each open, in order. */
    public val lastEventIds: List<String?>
        get() = recordedLastEventIds

    /** Collectors currently inside an open stream; zero proves a cancelled stream stopped. */
    public val activeCollectors: Int
        get() = active.get()

    /**
     * Returns a cold flow that replays the next scripted connection and records the request.
     *
     * @throws IllegalStateException when more connections are opened than scripted
     */
    public override fun open(
        request: SseRequest,
        lastEventId: String?,
    ): Flow<ByteArray> =
        flow {
            val connection =
                remaining.removeFirstOrNull()
                    ?: error(
                        "no scripted connection left for open number ${recordedRequests.size + 1}",
                    )
            recordedRequests += request
            recordedLastEventIds += lastEventId
            active.incrementAndGet()
            try {
                emitScript(connection)
            } finally {
                active.decrementAndGet()
            }
        }

    private suspend fun FlowCollector<ByteArray>.emitScript(connection: ScriptedConnection) {
        connection.failure?.let { throw it }
        delay(connection.delayBeforeChunksMillis)
        var remainingBytes = connection.cutAfterBytes
        var isFirstChunk = true
        for (chunk in connection.chunks) {
            if (!isFirstChunk) {
                delay(connection.delayBetweenChunksMillis)
            }
            isFirstChunk = false
            val limit = remainingBytes
            if (limit != null && chunk.size > limit) {
                emit(chunk.copyOf(limit))
                throw IOException("connection cut after $limit bytes")
            }
            emit(chunk)
            if (limit != null) {
                remainingBytes = limit - chunk.size
            }
        }
        if (connection.hangAfterChunks) {
            awaitCancellation()
        }
    }
}
