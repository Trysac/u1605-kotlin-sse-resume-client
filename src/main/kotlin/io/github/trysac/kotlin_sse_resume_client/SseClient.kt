package io.github.trysac.kotlin_sse_resume_client

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.TimeoutCancellationException
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.FlowCollector
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.launch
import kotlinx.coroutines.withTimeout
import java.io.IOException
import kotlin.random.Random
import kotlin.time.Duration
import kotlin.time.Duration.Companion.milliseconds

/**
 * A server-sent events client that reconnects a cut stream and keeps the answer exact.
 *
 * [events] opens one stream per reconnection through the injected [SseTransport], parses every
 * connection with its own [SseParser], and passes events on to the collector in stream order. A cut
 * is any [IOException] or any silence longer than [SseOptions.idleTimeout]; after a cut the client
 * waits with exponential backoff plus a random part taken from the injected [Random], honours a
 * `retry` field sent by the server, and sends the `Last-Event-ID` header of the last event it saw.
 * Ids that were already passed on are dropped, so a server that repeats events does not duplicate
 * text. When the server cannot resume, the flow fails with [ResumeNotSupportedException] instead of
 * inventing the missing part of the answer.
 *
 * @param transport the implementation that opens the streams
 * @param options the byte limit, the silence limit and the backoff tuning of this client
 * @param random the source of the random part of every backoff wait, injectable for tests
 */
public class SseClient(
    private val transport: SseTransport,
    private val options: SseOptions = SseOptions(),
    private val random: Random = Random.Default,
) {
    /**
     * Returns a cold flow of the events of [request], reconnecting whenever the stream is cut.
     *
     * No connection is opened before the returned flow is collected, and collecting it twice opens
     * the stream twice. The flow completes normally when the server closes the response without a
     * further cut. It fails with [ResumeNotSupportedException] when a cut cannot be resumed, with
     * [EventTooLargeException] when an event grows past [SseOptions.maxEventBytes], and with the
     * cause of the cut once [SseOptions.maxAttempts] reconnections were used up.
     *
     * @param request the request that opens the stream
     * @return a cold flow of the events of the stream, in the order the server produced them
     */
    public fun events(request: SseRequest): Flow<SseEvent> =
        flow {
            val state = StreamState()
            var cut = collectConnection(request, state)
            while (cut != null) {
                if (state.delivered && state.lastEventId == null) {
                    throw ResumeNotSupportedException.cutWithoutKnownId()
                }
                if (state.attempt >= options.maxAttempts) {
                    throw cut
                }
                delay(waitBefore(state))
                state.attempt += 1
                state.resuming = true
                state.firstEventSeen = false
                cut = collectConnection(request, state)
            }
        }

    /**
     * Collects one connection and returns the reason it ended badly, or `null` when the server
     * closed the response normally.
     */
    private suspend fun FlowCollector<SseEvent>.collectConnection(
        request: SseRequest,
        state: StreamState,
    ): Throwable? {
        val parser = SseParser(options.maxEventBytes)
        val outcome =
            runCatching {
                transport
                    .open(request, state.lastEventId)
                    .collectWithin(options.idleTimeout) { chunk -> passOn(parser.feed(chunk), state) }
            }
        return when (val failure = outcome.exceptionOrNull()) {
            null -> null
            is TimeoutCancellationException -> failure
            is CancellationException -> throw failure
            is IOException -> failure
            else -> throw failure
        }
    }

    /** Emits every event of [events] that the stream has not passed on yet. */
    private suspend fun FlowCollector<SseEvent>.passOn(
        events: List<SseEvent>,
        state: StreamState,
    ) {
        for (event in events) {
            if (accepts(event, state)) {
                emit(event)
                state.delivered = true
                state.attempt = 0
            }
        }
    }

    /**
     * Records what [event] tells about the stream and decides whether it reaches the collector.
     *
     * @throws ResumeNotSupportedException when the first event of a reconnection has no id
     */
    private fun accepts(
        event: SseEvent,
        state: StreamState,
    ): Boolean {
        val id = event.id
        if (id != null) {
            state.lastEventId = id
        }
        event.retryMillis?.let { millis -> state.lastRetry = millis.milliseconds }
        if (state.resuming && !state.firstEventSeen) {
            state.firstEventSeen = true
            if (id == null) {
                throw ResumeNotSupportedException.firstEventWithoutId()
            }
        }
        if (id == null) {
            return true
        }
        return state.passed.add(id)
    }

    /** The backoff wait before the reconnection that follows the attempts recorded in [state]. */
    private fun waitBefore(state: StreamState): Duration =
        RetryPolicy.delayFor(
            attempt = state.attempt,
            lastRetry = state.lastRetry,
            baseDelay = options.baseDelay,
            maxDelay = options.maxDelay,
            random = random,
        )

    /** The mutable state one collection of [events] carries over its reconnections. */
    private class StreamState {
        val passed: MutableSet<String> = mutableSetOf()
        var lastEventId: String? = null
        var lastRetry: Duration? = null
        var attempt: Int = 0
        var delivered: Boolean = false
        var resuming: Boolean = false
        var firstEventSeen: Boolean = false
    }
}

/**
 * Collects [this] stream of chunks, running [action] for every chunk that arrived, and gives up
 * when no chunk arrives for [limit].
 *
 * The `timeout` operator of `kotlinx.coroutines.flow` must not be used here: it buffers the
 * emissions of its source in a conflated channel and therefore loses the last chunks that arrived
 * just before the cut, which is exactly the text a reconnection must resume from. This function
 * instead moves the chunks through a rendezvous [Channel] and processes each of them outside the
 * `withTimeout` of the next one, so every received chunk reaches [action] before the silence limit
 * is seen. The exception that ended the stream is thrown to the caller, and a silence longer than
 * [limit] ends this function with the [TimeoutCancellationException] of `withTimeout`.
 *
 * @param limit the longest silence between two chunks that is tolerated
 * @param action called for every chunk, in arrival order, outside the silence limit
 */
internal suspend fun Flow<ByteArray>.collectWithin(
    limit: Duration,
    action: suspend (ByteArray) -> Unit,
) {
    coroutineScope {
        val chunks = Channel<ByteArray>()
        val collector =
            launch {
                val ended = runCatching { collect { chunks.send(it) } }
                val error = ended.exceptionOrNull()
                if (error == null) {
                    chunks.close(null)
                } else {
                    chunks.close(error)
                }
            }
        try {
            while (true) {
                val received = withTimeout(limit) { chunks.receiveCatching() }
                received.exceptionOrNull()?.let { throw it }
                val chunk = received.getOrNull() ?: break
                action(chunk)
            }
        } finally {
            collector.cancel()
        }
    }
}
