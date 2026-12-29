package io.github.trysac.kotlin_sse_resume_client

import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource

/**
 * Tests of [SseParser]: the `data`, `event`, `id` and `retry` fields, comments, the byte order
 * mark, LF, CR and CRLF line ends, chunks cut at any byte and the event byte limit.
 */
class SseParserTest {
    @Test
    fun parserStartsWithNoIdAndIgnoresEmptyChunks() {
        val parser = SseParser(MAX_EVENT_BYTES)
        assertNull(parser.lastEventId)
        assertNull(parser.retryMillis)
        assertEquals(emptyList<SseEvent>(), parser.feed(ByteArray(0)))
    }

    @Test
    fun dataFieldBecomesAnEvent() {
        val events = SseParser(MAX_EVENT_BYTES).feedText("data: hello\n\n")
        val want = SseEvent(id = null, event = "message", data = "hello", retryMillis = null)
        assertEquals(listOf(want), events)
    }

    @Test
    fun dataFieldLinesAreJoinedAndAnEmptyValueStillDispatches() {
        val parser = SseParser(MAX_EVENT_BYTES)
        val joined = parser.feedText("data: first\ndata: second\n\n")
        assertEquals(listOf("first\nsecond"), joined.map { it.data })
        val empty = parser.feedText("data:\n\n")
        assertEquals(listOf(""), empty.map { it.data })
    }

    @Test
    fun eventFieldSetsTheTypeAndIsResetForTheNextEvent() {
        val events = SseParser(MAX_EVENT_BYTES).feedText("event: delta\ndata: 1\n\ndata: 2\n\n")
        assertEquals(listOf("delta", "message"), events.map { it.event })
        assertEquals(listOf("1", "2"), events.map { it.data })
    }

    @Test
    fun idFieldTravelsWithItsEventAndBecomesTheLastEventId() {
        val parser = SseParser(MAX_EVENT_BYTES)
        val events = parser.feedText("id: 7\ndata: a\n\ndata: b\n\n")
        assertEquals(listOf("7", null), events.map { it.id })
        assertEquals("7", parser.lastEventId)
        assertEquals(emptyList<SseEvent>(), parser.feedText("id: 8\n\n"))
        assertEquals("8", parser.lastEventId)
    }

    @Test
    fun idContainingNulIsIgnored() {
        val parser = SseParser(MAX_EVENT_BYTES)
        val events = parser.feedText("id: a\u0000b\ndata: x\n\n")
        assertNull(events.single().id)
        assertNull(parser.lastEventId)
    }

    @Test
    fun retryFieldSetsTheReconnectionDelay() {
        val parser = SseParser(MAX_EVENT_BYTES)
        val events = parser.feedText("retry: 250\n\ndata: a\n\nretry: 500\ndata: b\n\n")
        assertEquals(listOf(250L, 500L), events.map { it.retryMillis })
        assertEquals(500L, parser.retryMillis)
    }

    @Test
    fun nonNumericRetryIsIgnored() {
        val parser = SseParser(MAX_EVENT_BYTES)
        val events = parser.feedText("retry: soon\nretry: 12x\nretry: \ndata: a\n\n")
        assertNull(parser.retryMillis)
        assertNull(events.single().retryMillis)
    }

    @Test
    fun commentsAndUnknownFieldsAreIgnored() {
        val events = SseParser(MAX_EVENT_BYTES).feedText(": keep-alive\nunknown\ndata: a\n\n")
        assertEquals(listOf("a"), events.map { it.data })
    }

    @Test
    fun byteOrderMarkIsRemovedFromTheFirstLineOnly() {
        val parser = SseParser(MAX_EVENT_BYTES)
        val first = parser.feedText("\uFEFFdata: a\n\n")
        assertEquals(listOf("a"), first.map { it.data })
        val later = parser.feedText("\uFEFFdata: ignored\ndata: kept\n\n")
        assertEquals(listOf("kept"), later.map { it.data })
    }

    @ParameterizedTest
    @ValueSource(strings = ["\n", "\r", "\r\n"])
    fun lineEndsSeparateFieldsAndEvents(lineEnd: String) {
        val stream = "data: a$lineEnd" + "data: b$lineEnd" + "$lineEnd"
        val events = SseParser(MAX_EVENT_BYTES).feedText(stream)
        assertEquals(listOf("a\nb"), events.map { it.data })
    }

    @Test
    fun chunksMayBeCutAtAnyByteIncludingInsideACharacter() {
        val bytes = "\uFEFFdata: \u00e9\rid: 1\r\rdata: dropped\n".toByteArray()
        val parser = SseParser(MAX_EVENT_BYTES)
        val events =
            bytes.indices.flatMap { index ->
                parser.feed(bytes.copyOfRange(index, index + 1))
            }
        val want = SseEvent(id = "1", event = "message", data = "\u00e9", retryMillis = null)
        assertEquals(listOf(want), events)
    }

    @Test
    fun anEventIsReturnedOnlyWhenItsEmptyLineArrives() {
        val parser = SseParser(MAX_EVENT_BYTES)
        assertEquals(emptyList<SseEvent>(), parser.feedText("data: a\ndata: b\n"))
        val events = parser.feedText("\n")
        assertEquals(listOf("a\nb"), events.map { it.data })
    }

    @Test
    fun byteLimitCountsEveryLineOfOneEventAndResetsBetweenEvents() {
        val parser = SseParser(EXACT_EVENT_BYTES)
        val events = parser.feedText("data:x\n\ndata:x\n\n")
        assertEquals(listOf("x", "x"), events.map { it.data })
    }

    @Test
    fun eventAboveTheByteLimitThrows() {
        val parser = SseParser(EXACT_EVENT_BYTES - 1)
        val error = assertThrows<EventTooLargeException> { parser.feedText("data:x\n\n") }
        assertEquals(EXACT_EVENT_BYTES - 1, error.maxEventBytes)
        assertEquals(EXACT_EVENT_BYTES, error.sizeBytes)
        assertEquals("event of 8 bytes exceeds 7 bytes", error.message)
    }

    /** A server that never ends its line must hit the limit while the line is still open. */
    @Test
    fun aLineThatNeverEndsHitsTheByteLimit() {
        val parser = SseParser(EXACT_EVENT_BYTES)
        assertTrue(parser.feedText("data:xyz").isEmpty())
        val error = assertThrows<EventTooLargeException> { parser.feedText("z") }
        assertEquals(EXACT_EVENT_BYTES + 1, error.sizeBytes)
    }

    @Test
    fun commentLinesCountTowardsTheByteLimit() {
        val error = assertThrows<EventTooLargeException> { SseParser(11).feedText(": 12345678\n\n") }
        assertEquals(12, error.sizeBytes)
    }

    @Test
    fun maxEventBytesMustBePositive() {
        val error = assertThrows<IllegalArgumentException> { SseParser(0) }
        assertEquals("maxEventBytes must be greater than zero, was 0", error.message)
    }

    private fun SseParser.feedText(text: String): List<SseEvent> = feed(text.toByteArray())

    private companion object {
        /**
         * A byte limit large enough for every small stream used by these tests.
         */
        private const val MAX_EVENT_BYTES = 4096

        /**
         * The exact number of bytes the parser accounts for the event `data:x` followed by its
         * empty line: 6 line bytes plus one for the LF, plus one for the LF of the empty line.
         */
        private const val EXACT_EVENT_BYTES = 8
    }
}
