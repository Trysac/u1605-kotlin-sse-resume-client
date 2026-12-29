package io.github.trysac.kotlin_sse_resume_client

import kotlinx.coroutines.flow.flowOf
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.test.runTest
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test

/** The payload an OpenAI-compatible server sends as the last event of an answer. */
private const val DONE = "[DONE]"

/** Tests of the [chatDeltas] adapter over OpenAI-compatible chat streams. */
class ChatDeltasTest {
    @Test
    fun textDeltasKeepTheServerOrder() =
        runTest {
            val chunks =
                flowOf(
                    event("""{"choices":[{"delta":{"content":"Hel"}}]}"""),
                    event("""{"choices":[{"delta":{"content":"lo"}}]}"""),
                    event("""{"choices":[{"delta":{},"finish_reason":"stop"}]}"""),
                )

            assertEquals(
                listOf(
                    ChatDelta.Text("Hel"),
                    ChatDelta.Text("lo"),
                    ChatDelta.Finish("stop"),
                ),
                chunks.chatDeltas().toList(),
            )
        }

    @Test
    fun doneEndsTheAnswerWithANullReason() =
        runTest {
            val chunks =
                flowOf(
                    event("""{"choices":[{"delta":{"content":"Hel"}}]}"""),
                    event("""{"choices":[{"delta":{"content":"lo"}}]}"""),
                    event(DONE),
                )

            assertEquals(
                listOf(
                    ChatDelta.Text("Hel"),
                    ChatDelta.Text("lo"),
                    ChatDelta.Finish(reason = null),
                ),
                chunks.chatDeltas().toList(),
            )
        }

    @Test
    fun doneAfterAFinishReasonAddsNothing() =
        runTest {
            val chunks =
                flowOf(
                    event("""{"choices":[{"delta":{},"finish_reason":"length"}]}"""),
                    event(DONE),
                )

            assertEquals(
                listOf(ChatDelta.Finish("length")),
                chunks.chatDeltas().toList(),
            )
        }

    @Test
    fun nullFinishReasonDoesNotEndTheAnswer() =
        runTest {
            val chunks =
                flowOf(
                    event("""{"choices":[{"delta":{"content":"hi"},"finish_reason":null}]}"""),
                    event(DONE),
                )

            assertEquals(
                listOf(ChatDelta.Text("hi"), ChatDelta.Finish(reason = null)),
                chunks.chatDeltas().toList(),
            )
        }

    @Test
    fun toolCallPartsAreJoinedByIndexAndEmittedBeforeFinish() =
        runTest {
            val a = """{"index":0,"id":"c1","function":{"name":"weather","arguments":"{\"city\":\""}}"""
            val b = """{"index":1,"id":"c2","function":{"name":"route","arguments":"{\"from\":\""}}"""
            val c = """{"index":1,"function":{"arguments":"Home\"}"}}"""
            val d = """{"index":0,"function":{"arguments":"Berlin\"}"}}"""
            val e = """{"index":2,"function":{"arguments":"{}"}}"""
            val chunks =
                flowOf(
                    event(part(a)),
                    event(part(b)),
                    event(part(c)),
                    event(part(d)),
                    event(part(e)),
                    event("""{"choices":[{"delta":{},"finish_reason":"tool_calls"}]}"""),
                )

            assertEquals(
                listOf(
                    ChatDelta.ToolCall(
                        index = 0,
                        id = "c1",
                        name = "weather",
                        arguments = "{\"city\":\"Berlin\"}",
                    ),
                    ChatDelta.ToolCall(
                        index = 1,
                        id = "c2",
                        name = "route",
                        arguments = "{\"from\":\"Home\"}",
                    ),
                    ChatDelta.ToolCall(index = 2, id = null, name = null, arguments = "{}"),
                    ChatDelta.Finish("tool_calls"),
                ),
                chunks.chatDeltas().toList(),
            )
        }

    @Test
    fun doneFlushesPendingToolCallsBeforeTheNullFinish() =
        runTest {
            val a = """{"index":0,"id":"c1","function":{"name":"weather","arguments":"{\"q\":\""}}"""
            val b = """{"index":0,"function":{"arguments":"Rome\"}"}}"""
            val chunks = flowOf(event(part(a)), event(part(b)), event(DONE))

            assertEquals(
                listOf(
                    ChatDelta.ToolCall(
                        index = 0,
                        id = "c1",
                        name = "weather",
                        arguments = "{\"q\":\"Rome\"}",
                    ),
                    ChatDelta.Finish(reason = null),
                ),
                chunks.chatDeltas().toList(),
            )
        }

    @Test
    fun blankAndNonJsonPayloadsAreIgnored() =
        runTest {
            val chunks =
                flowOf(
                    event(""),
                    event("   "),
                    event("ping"),
                    event("""{"choices":[]}"""),
                    event("""{"id":"chatcmpl-1","object":"chat.completion.chunk"}"""),
                )

            assertEquals(emptyList<ChatDelta>(), chunks.chatDeltas().toList())
        }

    @Test
    fun malformedPayloadPropagatesTheJsonError() =
        runTest {
            val chunks = flowOf(event("""{"choices":[{"delta":{"content":"""""))

            val error = failureOfType<IllegalArgumentException> { chunks.chatDeltas().toList() }
            assertTrue(error.message?.isNotBlank() == true)
        }

    /**
     * Asserts that [block] ends with an exception of type [T] and returns it, so the test can
     * also check its message.
     */
    private suspend inline fun <reified T : Throwable> failureOfType(block: suspend () -> Unit): T {
        val error = runCatching { block() }.exceptionOrNull()
        if (error !is T) {
            throw AssertionError("expected ${T::class.simpleName} but the flow ended with $error")
        }
        return error
    }

    /**
     * Wraps one tool-call part into a chat chunk carrying a single choice.
     */
    private fun part(toolCall: String): String = """{"choices":[{"delta":{"tool_calls":[$toolCall]}}]}"""

    /**
     * Builds one server-sent event with [data] as its payload.
     */
    private fun event(data: String): SseEvent = SseEvent(id = null, data = data, retryMillis = null)
}
