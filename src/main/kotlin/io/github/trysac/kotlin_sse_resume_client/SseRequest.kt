package io.github.trysac.kotlin_sse_resume_client

/**
 * One request that opens a server-sent events stream.
 *
 * @property url absolute URL of the streaming endpoint
 * @property method HTTP method used to open the stream, `GET` by default
 * @property headers request headers; `Last-Event-ID` is added by [SseClient] on reconnection
 * @property body optional request body, used by POST streaming endpoints
 */
public data class SseRequest(
    /** Absolute URL of the streaming endpoint. */
    public val url: String,
    /** HTTP method used to open the stream, `GET` by default. */
    public val method: String = DEFAULT_METHOD,
    /** Request headers; `Last-Event-ID` is added by [SseClient] on reconnection. */
    public val headers: Map<String, String> = emptyMap(),
    /** Optional request body, used by POST streaming endpoints. */
    public val body: String? = null,
) {
    init {
        require(url.isNotBlank()) { "url must not be blank" }
        require(method.isNotBlank()) { "method must not be blank" }
    }

    /** Constants of [SseRequest]. */
    public companion object {
        /** The HTTP method used when none is given. */
        public const val DEFAULT_METHOD: String = "GET"
    }
}
