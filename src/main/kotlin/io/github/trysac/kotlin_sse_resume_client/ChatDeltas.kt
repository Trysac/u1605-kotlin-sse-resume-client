package io.github.trysac.kotlin_sse_resume_client

import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.flow
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonElement
import kotlinx.serialization.json.JsonNull
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive

/**
 * The payload an OpenAI-compatible server sends as the last event of an answer.
 */
private const val DONE_PAYLOAD = "[DONE]"

private const val CHOICES_FIELD = "choices"

private const val DELTA_FIELD = "delta"

private const val CONTENT_FIELD = "content"

private const val TOOL_CALLS_FIELD = "tool_calls"

private const val FUNCTION_FIELD = "function"

private const val INDEX_FIELD = "index"

private const val ID_FIELD = "id"

private const val NAME_FIELD = "name"

private const val ARGUMENTS_FIELD = "arguments"

private const val FINISH_REASON_FIELD = "finish_reason"

/**
 * Adapts [this] stream of server-sent events to the chat chunks of an OpenAI-compatible answer.
 *
 * Every event payload is read as JSON with the dynamic [JsonElement] API: the text of
 * `choices[].delta.content` becomes a [ChatDelta.Text], the finish reason of `choices[]`
 * `finish_reason` makes a [ChatDelta.Finish] and the parts of `choices[].delta.tool_calls` are
 * joined by their `index` and emitted as one complete [ChatDelta.ToolCall] before that finish.
 * A payload equal to `[DONE]` ends the stream after the tool calls still in flight were emitted.
 *
 * The returned flow is cold: every collector parses the events again, no state is shared between
 * collectors and no coroutine is started by the call itself.
 *
 * Events whose payload is blank are ignored, and so are payloads that are not a JSON object, which
 * keeps keep-alives and providers that send extra fields harmless. A payload that starts with `{`
 * but is not valid JSON propagates the `IllegalArgumentException` of the JSON reader.
 *
 * @return a cold flow of [ChatDelta] values, in the order the server sent them
 */
public fun Flow<SseEvent>.chatDeltas(): Flow<ChatDelta> =
    flow {
        val decoder = ChatDeltaDecoder()
        var done = false
        collect { event ->
            val payload = event.data.trim()
            if (payload.isEmpty()) {
                return@collect
            }
            if (payload == DONE_PAYLOAD) {
                decoder.done().forEach { emit(it) }
                done = true
            } else {
                decoder.accept(payload).forEach { emit(it) }
            }
        }
        if (!done) {
            decoder.end().forEach { emit(it) }
        }
    }

/**
 * One incomplete tool call, built from the parts of its index while the stream is still open.
 */
private class PendingToolCall {
    /**
     * The call identifier, kept from the first part that carried one.
     */
    public var id: String? = null

    /**
     * The function name, kept from the first part that carried one.
     */
    public var name: String? = null

    /**
     * The argument fragments, appended in arrival order.
     */
    public val arguments: StringBuilder = StringBuilder()
}

/**
 * Turns chat chunk payloads into [ChatDelta] values, joining tool-call parts by index.
 */
private class ChatDeltaDecoder {
    private val pending = mutableMapOf<Int, PendingToolCall>()

    private var finished = false

    /**
     * Reads one payload and returns the deltas it produced, in order.
     */
    public fun accept(payload: String): List<ChatDelta> {
        val deltas = mutableListOf<ChatDelta>()
        choices(payload).forEach { choice ->
            acceptChoice(choice, deltas)
        }
        return deltas
    }

    /**
     * Emits the tool calls whose parts are complete, without inventing a finish reason.
     */
    public fun end(): List<ChatDelta> = completeToolCalls()

    /**
     * Emits the tool calls still in flight and, when the server reported no finish reason yet, a
     * [ChatDelta.Finish] with a null reason.
     */
    public fun done(): List<ChatDelta> {
        val deltas = completeToolCalls().toMutableList()
        if (!finished) {
            finished = true
            deltas.add(ChatDelta.Finish(reason = null))
        }
        return deltas
    }

    private fun acceptChoice(
        choice: JsonObject,
        deltas: MutableList<ChatDelta>,
    ) {
        (choice[DELTA_FIELD] as? JsonObject)?.let { delta ->
            delta.stringOf(CONTENT_FIELD)?.let { deltas.add(ChatDelta.Text(it)) }
            addToolCalls(delta[TOOL_CALLS_FIELD])
        }
        if (finished) {
            return
        }
        choice.stringOf(FINISH_REASON_FIELD)?.let { reason ->
            finished = true
            deltas.addAll(completeToolCalls())
            deltas.add(ChatDelta.Finish(reason))
        }
    }

    private fun addToolCalls(element: JsonElement?) {
        val parts = element as? JsonArray ?: return
        parts.forEach { part ->
            val piece = part as? JsonObject ?: return@forEach
            val index = piece.intOf(INDEX_FIELD)
            val call = pending.getOrPut(index) { PendingToolCall() }
            if (call.id == null) {
                piece.stringOf(ID_FIELD)?.let { call.id = it }
            }
            val function = piece[FUNCTION_FIELD] as? JsonObject ?: return@forEach
            if (call.name == null) {
                function.stringOf(NAME_FIELD)?.let { call.name = it }
            }
            function.stringOf(ARGUMENTS_FIELD)?.let { call.arguments.append(it) }
        }
    }

    private fun completeToolCalls(): List<ChatDelta> {
        val calls =
            pending.entries
                .sortedBy { it.key }
                .map { (index, call) ->
                    ChatDelta.ToolCall(
                        index = index,
                        id = call.id,
                        name = call.name,
                        arguments = call.arguments.toString(),
                    )
                }
        pending.clear()
        return calls
    }
}

/**
 * Reads the `choices` array of a chunk payload, or nothing when the payload is not an object.
 */
private fun choices(payload: String): List<JsonObject> {
    if (!payload.startsWith("{")) {
        return emptyList()
    }
    val root = Json.parseToJsonElement(payload) as? JsonObject
    val array = root?.get(CHOICES_FIELD) as? JsonArray
    return array?.mapNotNull { it as? JsonObject } ?: emptyList()
}

/**
 * Reads the string field [name] of this object, or null when it is absent or JSON null.
 */
private fun JsonElement.stringOf(name: String): String? {
    val value = (this as? JsonObject)?.get(name) ?: return null
    return if (value is JsonPrimitive && value !is JsonNull) value.content else null
}

/**
 * Reads the integer field [name] of this object, or zero when it is absent or not a number.
 */
private fun JsonObject.intOf(name: String): Int = (this[name] as? JsonPrimitive)?.content?.toIntOrNull() ?: 0
