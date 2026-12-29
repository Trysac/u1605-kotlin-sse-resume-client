package io.github.trysac.kotlin_sse_resume_client

import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.test.runTest
import net.jqwik.api.ForAll
import net.jqwik.api.Property
import net.jqwik.api.constraints.IntRange
import org.junit.jupiter.api.Assertions.assertEquals
import kotlin.random.Random

/** Property tests that cut one response at every byte and reconnect. */
class SseClientCutTest {
    @Property
    fun cuttingTheResponseAtAnyByteRebuildsTheIdenticalText(
        @ForAll @IntRange(min = 0, max = MAX_CUT) cut: Int,
    ) {
        val body = RESPONSE.toByteArray(Charsets.UTF_8)
        assertEquals(MAX_CUT, body.size, "RESPONSE byte size changed, update MAX_CUT")
        val transport =
            FakeTransport(
                listOf(
                    ScriptedConnection(chunks = listOf(body), cutAfterBytes = cut),
                    ScriptedConnection(chunks = listOf(body)),
                ),
            )
        runTest {
            val client =
                SseClient(
                    transport = transport,
                    options = SseOptions(),
                    random = Random(SEED),
                )
            val events = client.events(SseRequest(url = URL)).toList()
            assertEquals(listOf("1", "2", "3"), events.map { it.id })
            assertEquals("abcdef", events.map { it.data }.joinToString(""))
            val wantLastIds =
                if (cut >= MAX_CUT) {
                    listOf<String?>(null)
                } else {
                    listOf(null, lastDeliveredId(cut))
                }
            assertEquals(wantLastIds, transport.lastEventIds)
        }
    }

    private fun lastDeliveredId(cut: Int): String? {
        var last: String? = null
        for (index in BLOCKS.indices) {
            if (cut >= BLOCK_ENDS[index]) {
                last = IDS[index]
            }
        }
        return last
    }

    private companion object {
        const val MAX_CUT: Int = 48
        const val SEED: Int = 7
        const val URL: String = "http://127.0.0.1/stream"

        val IDS: List<String> = listOf("1", "2", "3")
        val BLOCKS: List<String> =
            listOf(
                "id: 1\ndata: abc\n\n",
                "id: 2\ndata: de\n\n",
                "id: 3\ndata: f\n\n",
            )
        val RESPONSE: String = BLOCKS.joinToString("")
        val BLOCK_ENDS: List<Int> =
            BLOCKS
                .runningFold(0) { acc, block -> acc + block.toByteArray(Charsets.UTF_8).size }
                .drop(1)
    }
}
