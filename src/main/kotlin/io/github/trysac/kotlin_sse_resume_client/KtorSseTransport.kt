package io.github.trysac.kotlin_sse_resume_client

import io.ktor.client.HttpClient
import io.ktor.client.request.header
import io.ktor.client.request.prepareRequest
import io.ktor.client.request.setBody
import io.ktor.client.request.url
import io.ktor.client.statement.bodyAsChannel
import io.ktor.http.HttpMethod
import io.ktor.http.isSuccess
import io.ktor.utils.io.ByteReadChannel
import io.ktor.utils.io.readAvailable
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.emitAll
import kotlinx.coroutines.flow.flow

/**
 * [SseTransport] backed by a Ktor Client.
 *
 * This is the only file of the library that depends on Ktor: everything above it works on the
 * [SseTransport] interface, so a test or another HTTP client can replace it without touching the
 * parser, the retry logic or the event model. The response body is read as bytes through its
 * channel and emitted chunk by chunk, never collected into one string, so a long or endless stream
 * costs no more memory than the chunk size and every chunk reaches the collector while the server
 * is still producing it.
 *
 * @param client the Ktor client used to open the connections; it is not closed by this class
 */
public class KtorSseTransport(
    private val client: HttpClient,
) : SseTransport {
    /**
     * Opens [request] with [client] and emits the response body in chunks.
     *
     * The returned flow is cold: nothing is sent before it is collected. It completes when the
     * server closes the body, and the connection is closed as soon as the collector is cancelled,
     * because the call is made with `execute`, which releases the response when its block ends.
     *
     * An answer whose status is not 2xx is not a stream: collecting the flow then fails with an
     * [IllegalStateException] that names the status, before any byte is emitted. It is not an
     * `IOException`, so [SseClient] reports it at once instead of reconnecting.
     *
     * @param request the request that opens the stream
     * @param lastEventId id of the last event received by the caller, sent as `Last-Event-ID` when
     *   not `null`
     * @return a cold flow of the raw response bytes
     */
    override fun open(
        request: SseRequest,
        lastEventId: String?,
    ): Flow<ByteArray> =
        flow {
            client
                .prepareRequest(request.url) {
                    method = HttpMethod.parse(request.method)
                    request.headers.forEach { (name, value) -> header(name, value) }
                    if (lastEventId != null) {
                        header(LAST_EVENT_ID_HEADER, lastEventId)
                    }
                    val body = request.body
                    if (body != null) {
                        setBody(body)
                    }
                }.execute { response ->
                    check(response.status.isSuccess()) {
                        "the server answered HTTP ${response.status.value} instead of a stream"
                    }
                    emitAll(response.bodyAsChannel().chunks())
                }
        }

    /** Constants of this transport. */
    private companion object {
        /** Name of the header that carries the last received event id. */
        private const val LAST_EVENT_ID_HEADER: String = "Last-Event-ID"
    }
}

/** Size, in bytes, of the buffer the response body is read into. */
private const val CHUNK_BYTES: Int = 8 * 1024

/**
 * The bytes of this channel as they arrive.
 *
 * `readAvailable` returns -1 both at the end of the body and when the connection was cut, so the
 * cause of the closing is checked: without it a cut answer would pass for a complete one.
 */
internal fun ByteReadChannel.chunks(): Flow<ByteArray> =
    flow {
        val buffer = ByteArray(CHUNK_BYTES)
        while (true) {
            val read = readAvailable(buffer, 0, CHUNK_BYTES)
            if (read < 0) {
                closedCause?.let { cause -> throw cause }
                break
            }
            if (read > 0) {
                emit(buffer.copyOf(read))
            }
        }
    }
