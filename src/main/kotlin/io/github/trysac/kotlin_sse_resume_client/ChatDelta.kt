package io.github.trysac.kotlin_sse_resume_client

/**
 * One parsed piece of an OpenAI-compatible chat answer, produced by [chatDeltas] from a stream of
 * [SseEvent]s.
 *
 * The sealed interface has exactly three forms: incremental answer [Text], a complete tool call
 * [ToolCall] and the stream end [Finish]. Tool-call parts that arrive in several chunks are joined
 * by their index before a single [ToolCall] is emitted.
 */
public sealed interface ChatDelta {
    /**
     * A piece of the answer text, in the order the server sent it.
     *
     * @property text the text of this delta; it may be empty, never null
     */
    public data class Text(
        val text: String,
    ) : ChatDelta

    /**
     * A tool call, emitted complete: all parts that share its [index] are joined first.
     *
     * @property index the index the server used for this call, the join key of its parts
     * @property id the call identifier, null while the server did not repeat it
     * @property name the function name, null while the server did not repeat it
     * @property arguments the concatenated argument fragments as one JSON object string
     */
    public data class ToolCall(
        val index: Int,
        val id: String?,
        val name: String?,
        val arguments: String,
    ) : ChatDelta

    /**
     * The end of the answer, with the finish reason reported by the server.
     *
     * @property reason the finish reason such as `stop` or `tool_calls`, null when the server
     *   reported none
     */
    public data class Finish(
        val reason: String?,
    ) : ChatDelta
}
