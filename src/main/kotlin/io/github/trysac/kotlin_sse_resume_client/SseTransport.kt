package io.github.trysac.kotlin_sse_resume_client

import kotlinx.coroutines.flow.Flow

/**
 * Opens a server-sent events stream and emits its raw bytes.
 *
 * The implementation is responsible for the connection only: it never parses events and never
 * decodes the payload, so [SseParser] stays the single place where bytes become [SseEvent]. Every
 * emitted chunk is emitted as it arrives, without waiting for the whole response, because a
 * streaming answer must reach the caller while the server is still producing it.
 *
 * Implementations must be cold: no connection is opened before the returned [Flow] is collected,
 * and collecting it twice opens the connection twice.
 */
public interface SseTransport {
    /**
     * Opens the stream described by [request] and returns its body as a cold [Flow] of byte chunks.
     *
     * The flow completes normally when the server closes the response, and throws
     * [java.io.IOException] when the connection is cut, so a caller can tell a finished answer from
     * a broken one. Cancelling the collector closes the connection and leaves no live coroutine
     * behind.
     *
     * @param request the request that opens the stream
     * @param lastEventId id of the last event the caller received, sent as the `Last-Event-ID`
     *   header so a server that can resume continues after it; `null` on the first connection
     * @return a cold flow of the raw response bytes
     */
    public fun open(
        request: SseRequest,
        lastEventId: String?,
    ): Flow<ByteArray>
}
