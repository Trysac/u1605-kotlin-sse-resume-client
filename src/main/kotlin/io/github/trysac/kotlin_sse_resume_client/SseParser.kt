package io.github.trysac.kotlin_sse_resume_client

import java.io.ByteArrayOutputStream

/**
 * A byte-level parser of a server-sent events stream, following the WHATWG event stream model.
 *
 * The parser is fed the raw response bytes with [feed], in chunks of any size: it buffers bytes
 * (never characters), ends a line at LF, at CR or at CRLF, and decodes a line as UTF-8 only once
 * that line is complete, so a chunk cut in the middle of a multi-byte character is harmless.
 * Every call returns the events that were completed by those bytes; an event whose terminating
 * empty line never arrives is simply never returned and is discarded.
 *
 * A parser belongs to one connection and keeps no state a reconnection could use: the client
 * creates a new parser per connection and takes the resume position from [lastEventId].
 *
 * @param maxEventBytes the byte limit of one event, counted over the raw bytes of all the lines of
 *   the event that is still being collected (line terminators included); see
 *   [EventTooLargeException]
 */
public class SseParser(
    private val maxEventBytes: Int,
) {
    init {
        require(maxEventBytes > 0) { "maxEventBytes must be greater than zero, was $maxEventBytes" }
    }

    /**
     * The value of the most recent `id` field seen on this stream, or `null` when the stream sent
     * none. This is the value a client sends as the `Last-Event-ID` header when it reconnects.
     */
    public var lastEventId: String? = null
        private set

    /**
     * The reconnection delay in milliseconds requested by the most recent `retry` field of this
     * stream, or `null` when the stream requested none.
     */
    public var retryMillis: Long? = null
        private set

    private val line = ByteArrayOutputStream()
    private val data = StringBuilder()
    private var eventType: String? = null
    private var eventId: String? = null
    private var collectedBytes = 0
    private var afterCr = false
    private var firstLine = true

    /**
     * Feeds the next [bytes] of the response to this parser and returns the events they completed.
     *
     * Chunks may be cut anywhere, including inside a UTF-8 character or between the CR and the LF
     * of a CRLF line end: incomplete bytes stay buffered until the rest of the line arrives.
     *
     * @param bytes the raw bytes of the response read since the previous call
     * @return the events completed by these bytes, in the order the stream produced them; empty
     *   when the bytes only continued a line or an event that is not finished yet
     * @throws EventTooLargeException when the event being collected grows past `maxEventBytes`;
     *   the parser must then be discarded, because the bytes of the rejected event are gone
     */
    public fun feed(bytes: ByteArray): List<SseEvent> {
        val events = mutableListOf<SseEvent>()
        for (byte in bytes) {
            when (byte) {
                CR -> {
                    completeLine(events)
                    afterCr = true
                }

                // An LF directly after a CR is the second half of a CRLF and ends no line of its own.
                LF -> {
                    if (!afterCr) {
                        completeLine(events)
                    }
                    afterCr = false
                }

                else -> {
                    afterCr = false
                    line.write(byte.toInt())
                    // Checked per byte: a line that never ends must not grow without a limit.
                    checkLimit(collectedBytes + line.size())
                }
            }
        }
        return events
    }

    private fun completeLine(events: MutableList<SseEvent>) {
        val raw = line.toByteArray()
        line.reset()
        var text = raw.toString(Charsets.UTF_8)
        if (firstLine) {
            firstLine = false
            if (text.startsWith("\uFEFF")) {
                text = text.substring(1)
            }
        }
        accountBytes(raw.size + 1)
        if (text.isEmpty()) {
            dispatch(events)
            return
        }
        if (text.startsWith(":")) {
            return
        }
        val colon = text.indexOf(':')
        val field = if (colon < 0) text else text.substring(0, colon)
        val value = if (colon < 0) "" else text.substring(colon + 1).removePrefix(" ")
        applyField(field, value)
    }

    private fun applyField(
        field: String,
        value: String,
    ) {
        when (field) {
            "data" -> {
                data.append(value).append('\n')
            }

            "event" -> {
                eventType = value
            }

            "id" -> {
                if (value.indexOf('\u0000') < 0) {
                    lastEventId = value
                    eventId = value
                }
            }

            "retry" -> {
                applyRetry(value)
            }
        }
    }

    private fun applyRetry(value: String) {
        if (!RETRY_DIGITS.matches(value)) {
            return
        }
        val millis = value.toLongOrNull() ?: return
        retryMillis = millis
    }

    private fun accountBytes(lineBytes: Int) {
        collectedBytes += lineBytes
        checkLimit(collectedBytes)
    }

    private fun checkLimit(eventBytes: Int) {
        if (eventBytes > maxEventBytes) {
            throw EventTooLargeException(maxEventBytes, eventBytes)
        }
    }

    private fun dispatch(events: MutableList<SseEvent>) {
        if (data.isNotEmpty()) {
            events +=
                SseEvent(
                    id = eventId,
                    event = eventType ?: SseEvent.DEFAULT_EVENT,
                    data = data.substring(0, data.length - 1),
                    retryMillis = retryMillis,
                )
        }
        data.setLength(0)
        eventType = null
        eventId = null
        collectedBytes = 0
    }

    private companion object {
        /**
         * The carriage return byte, one of the two bytes that end a line.
         */
        private val CR: Byte = '\r'.code.toByte()

        /**
         * The line feed byte, one of the two bytes that end a line.
         */
        private val LF: Byte = '\n'.code.toByte()

        /**
         * The only spelling of a `retry` value the standard accepts: one or more ASCII digits.
         */
        private val RETRY_DIGITS = Regex("[0-9]+")
    }
}
