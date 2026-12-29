package io.github.trysac.kotlin_sse_resume_client

import net.jqwik.api.Example
import net.jqwik.api.ForAll
import net.jqwik.api.Label
import net.jqwik.api.Property
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue

/**
 * Property tests of [SseParser] over cut responses: a stream may be cut at any byte offset, also
 * inside a multi-byte UTF-8 character or between the CR and the LF of a CRLF line end, and the
 * parser must still return exactly the events it returns for the whole response.
 */
class SseParserSplitTest {
    /**
     * Every split point of the same response gives the same events.
     */
    @Property(tries = 500)
    @Label("every split point of the same response gives the same events")
    fun everySplitPointGivesTheSameEvents(
        @ForAll sampleIndex: Int,
        @ForAll splitIndex: Int,
    ) {
        val bytes = sample(sampleIndex).toByteArray(Charsets.UTF_8)
        val cut = Math.floorMod(splitIndex, bytes.size + 1)
        val (wholeEvents, wholeParser) = parse(listOf(bytes))
        val (cutEvents, cutParser) = parse(chunksAt(bytes, cut))
        assertEquals(wholeEvents, cutEvents)
        assertEquals(wholeParser.lastEventId, cutParser.lastEventId)
        assertEquals(wholeParser.retryMillis, cutParser.retryMillis)
    }

    /**
     * Feeding one single byte at a time gives the same events as feeding the whole response.
     */
    @Property(tries = 100)
    @Label("one byte at a time gives the same events")
    fun oneByteAtATimeGivesTheSameEvents(
        @ForAll sampleIndex: Int,
    ) {
        val bytes = sample(sampleIndex).toByteArray(Charsets.UTF_8)
        val (wholeEvents, _) = parse(listOf(bytes))
        val (byteEvents, _) = parse(bytes.map { byte -> byteArrayOf(byte) })
        assertEquals(wholeEvents, byteEvents)
    }

    /**
     * A cut that falls inside a multi-byte UTF-8 character changes nothing.
     */
    @Property(tries = 200)
    @Label("a cut inside a multi-byte character gives the same events")
    fun aCutInsideAMultiByteCharacterGivesTheSameEvents(
        @ForAll sampleIndex: Int,
        @ForAll cutIndex: Int,
    ) {
        val bytes = multibyteSample(sampleIndex).toByteArray(Charsets.UTF_8)
        val inside = continuationOffsets(bytes)
        assertTrue(inside.isNotEmpty(), "every sample must contain a multi-byte character")
        val cut = inside[Math.floorMod(cutIndex, inside.size)]
        val (wholeEvents, wholeParser) = parse(listOf(bytes))
        val (cutEvents, cutParser) = parse(chunksAt(bytes, cut))
        assertEquals(wholeEvents, cutEvents)
        assertEquals(wholeParser.lastEventId, cutParser.lastEventId)
    }

    /**
     * A worked example: every one of the split points of a response full of multi-byte characters.
     */
    @Example
    @Label("every split point of the same response gives the same events")
    fun everySplitPointOfAUnicodeResponseGivesTheSameEvents() {
        val bytes = UNICODE_RESPONSE.toByteArray(Charsets.UTF_8)
        val (expected, expectedParser) = parse(listOf(bytes))
        assertTrue(expected.isNotEmpty(), "the worked response must produce events")
        assertTrue(
            continuationOffsets(bytes).isNotEmpty(),
            "the worked response must contain a multi-byte character",
        )
        for (cut in 0..bytes.size) {
            val (events, parser) = parse(chunksAt(bytes, cut))
            assertEquals(expected, events, "events differ when the response is cut at byte $cut")
            assertEquals(expectedParser.lastEventId, parser.lastEventId, "cut at byte $cut")
        }
    }

    private fun parse(chunks: List<ByteArray>): Pair<List<SseEvent>, SseParser> {
        val parser = SseParser(EVENT_LIMIT)
        val events = chunks.flatMap { chunk -> parser.feed(chunk) }
        return events to parser
    }

    private fun chunksAt(
        bytes: ByteArray,
        cut: Int,
    ): List<ByteArray> = listOf(bytes.copyOfRange(0, cut), bytes.copyOfRange(cut, bytes.size))

    private fun sample(index: Int): String = SAMPLES[Math.floorMod(index, SAMPLES.size)]

    private fun multibyteSample(index: Int): String = MULTIBYTE_SAMPLES[Math.floorMod(index, MULTIBYTE_SAMPLES.size)]

    private fun continuationOffsets(bytes: ByteArray): List<Int> =
        bytes.indices.filter { index ->
            index > 0 && (bytes[index].toInt() and CONTINUATION_MASK) == CONTINUATION_BITS
        }

    private companion object {
        /**
         * The event limit of the parser under test: large enough that no sample is ever rejected.
         */
        private const val EVENT_LIMIT = Int.MAX_VALUE

        /**
         * Masks the six high bits of a byte, which tells a continuation byte from a lead byte.
         */
        private const val CONTINUATION_MASK = 0xC0

        /**
         * The two high bits carried by every continuation byte of a UTF-8 character.
         */
        private const val CONTINUATION_BITS = 0x80

        /**
         * Responses covering the whole event stream grammar, each cut at a different place.
         */
        private val SAMPLES =
            listOf(
                "data: hello\n\n",
                "data: first\ndata: second\n\n",
                "event: delta\nid: 7\nretry: 250\ndata: cafe \u00a0 ok\n\n",
                ": keep-alive only\ndata: omega\n\n",
                "data: crlf one\r\ndata: crlf two\r\n\r\n",
                "\uFEFFdata: bom\ndata: after bom\n\n",
                "id: 1\nevent: tool_call\ndata: tail one\n\nid: 2\ndata: tail two\n\n",
                "data: cr\rdata: also cr\r",
                "data: never dispatched\n",
            )

        /**
         * Responses that each contain at least one multi-byte UTF-8 character.
         */
        private val MULTIBYTE_SAMPLES =
            listOf(
                "data: caf\u00e9 \u00f1 \u03a9 \ud83c\udf89\n\n",
                "event: delta\nid: 3\ndata: {\"text\": \"\u65e5\u672c\u8a9e\"}\n\n",
                "\uFEFFdata: bom \u00e9\ndata: after\n\n",
            )

        /**
         * The response of the worked example: comments, fields and multi-byte characters.
         */
        private val UNICODE_RESPONSE =
            listOf(
                ": keep-alive",
                "event: delta",
                "id: 42",
                "retry: 250",
                "data: {\"text\": \"caf\u00e9 \u2014 na\u00efve \u2014 \u65e5\u672c\u8a9e\"}",
                "",
                "id: 43",
                "data: second event with \u00e9",
                "",
            ).joinToString("\n") + "\n"
    }
}
