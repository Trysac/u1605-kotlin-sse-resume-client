package io.github.trysac.kotlin_sse_resume_client

/**
 * One server-sent event, as produced by [SseParser] from the byte stream of a response.
 *
 * The fields follow the WHATWG server-sent events model: `data` holds the payload with the data
 * lines joined by `\n`, `event` is the event type (`message` when the stream carried no `event`
 * field), `id` is the last `id` field seen for this event (null when the stream never sent one,
 * which is what makes an event impossible to resume from) and `retryMillis` is the reconnection
 * delay in milliseconds sent by the most recent `retry` field (null when none was sent).
 *
 * Instances are value objects: two events with the same fields are equal, and copies created with
 * [copy] never change the stream they came from.
 */
public data class SseEvent(
    /**
     * The value of the last `id` field of this event, or `null` when the stream sent none.
     *
     * The client sends this value as the `Last-Event-ID` request header when it reconnects.
     */
    public val id: String?,
    /**
     * The event type, `message` when the stream carried no `event` field for this event.
     */
    public val event: String = DEFAULT_EVENT,
    /**
     * The event payload: the `data` lines of this event joined with `\n`.
     */
    public val data: String,
    /**
     * The reconnection delay in milliseconds requested by the stream with a `retry` field, or
     * `null` when the stream never requested one.
     */
    public val retryMillis: Long?,
) {
    /**
     * Returns a copy of this event with the given fields replaced, leaving the others unchanged.
     */
    public fun withId(newId: String?): SseEvent = copy(id = newId)

    /**
     * Returns a copy of this event with [data] appended after a `\n` separator, or the event
     * unchanged when its payload is still empty.
     */
    public fun withAppendedData(addition: String): SseEvent =
        if (data.isEmpty()) copy(data = addition) else copy(data = data + "\n" + addition)

    /** Constants of [SseEvent]. */
    public companion object {
        /**
         * The event type used when a stream event carries no `event` field.
         */
        public const val DEFAULT_EVENT: String = "message"
    }
}
