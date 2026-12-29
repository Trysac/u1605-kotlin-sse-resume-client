# kotlin-sse-resume-client

A server-sent events (SSE) client for Kotlin/JVM that survives cuts and never loses or repeats text.

On an unstable network a streamed answer is cut mid-flight. A naive client either drops the rest of
the answer or, if it reconnects and re-reads from the beginning, shows the first words twice. This
library reconnects with exponential backoff and jitter, sends `Last-Event-ID`, drops events the
server repeats, and fails loudly (`ResumeNotSupportedException`) when the server cannot resume, so
continuity is never invented.

- Byte-level WHATWG event-stream parser, safe at any cut point, including inside a UTF-8 character.
- Pluggable transport: an interface plus one Ktor Client implementation.
- Reconnection with capped exponential backoff, random jitter from an injected `Random`, and server
  `retry` honoured.
- Optional adapter for OpenAI-compatible chat chunks: text, tool calls joined by index, finish reason.

## Scope

| In scope | Out of scope |
|---|---|
| Reading SSE over HTTP(S), `GET` or `POST` | WebSockets |
| Resuming a cut stream via `Last-Event-ID` | Sending events to the server |
| Id de-duplication, backoff, idle timeout, byte limit | Providers that are not OpenAI-compatible |
| Adapting chat chunks to `ChatDelta` | Model inference, GPUs, real providers |

This is a plain Kotlin/JVM library: no Android plugin, and the JSON of the chat adapter is read with
the dynamic `kotlinx.serialization.json.JsonElement` API because the serialization compiler plugin
is not part of the build.

## Installation

The package is **not published to any registry**; nothing is uploaded from this repository. Install
it from the repository instead.

Runtime dependencies the module needs:

```text
org.jetbrains.kotlinx:kotlinx-coroutines-core
org.jetbrains.kotlinx:kotlinx-serialization-json
io.ktor:ktor-client-core            (only for KtorSseTransport)
```

### Option A: composite build (preferred)

```shell
git clone https://github.com/Trysac/u1605-kotlin-sse-resume-client.git
```

In the `settings.gradle.kts` of your project:

```kotlin
includeBuild("u1605-kotlin-sse-resume-client")
```

In the `build.gradle.kts` of your module, use the group and project name of the clone (Gradle
substitutes the included build by `group` and `rootProject.name`, so check `settings.gradle.kts` of
the clone if the name differs):

```kotlin
dependencies {
    implementation("io.github.trysac:kotlin-sse-resume-client:0.1.0")
}
```

### Option B: copy the sources

Copy `src/main/kotlin/io/github/trysac/kotlin_sse_resume_client/` into your own source set and add
the three dependencies above to your `build.gradle.kts`. The package is `io.github.trysac.kotlin_sse_resume_client`.

## Usage

The examples below run as written: each is a complete file that needs only the library and a local
fake, no network. Example 3 also needs an engine, here `io.ktor:ktor-client-mock:3.6.3`.

### 1. Parse bytes into events

```kotlin
import io.github.trysac.kotlin_sse_resume_client.SseParser

fun main() {
    val parser = SseParser(maxEventBytes = 64 * 1024)
    val events = parser.feed(""": keep-alive
id: 1
event: delta
data: Hel

id: 2
data: lo

""".encodeToByteArray())
    println(events)
    println(parser.lastEventId)
}
```

Chunks may be cut anywhere. The parser buffers bytes, ends a line at LF, CR or CRLF, removes a
leading BOM from the first line only, ignores lines that start with a colon, and decodes UTF-8 only
once a line is complete, so a cut inside a multi-byte character is harmless.

### 2. Stream a cut connection with resume

```kotlin
import io.github.trysac.kotlin_sse_resume_client.SseClient
import io.github.trysac.kotlin_sse_resume_client.SseOptions
import io.github.trysac.kotlin_sse_resume_client.SseRequest
import io.github.trysac.kotlin_sse_resume_client.SseTransport
import java.io.IOException
import kotlin.time.Duration
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.runBlocking

class DemoTransport : SseTransport {
    override fun open(request: SseRequest, lastEventId: String?): Flow<ByteArray> = flow {
        when (lastEventId) {
            null -> {
                emit("id: 1\ndata: Hel".encodeToByteArray())
                emit("lo\n\n".encodeToByteArray())
                throw IOException("connection cut")
            }
            "1" -> emit("id: 2\ndata: world\n\n".encodeToByteArray())
            else -> Unit
        }
    }
}

fun main() = runBlocking {
    val client = SseClient(
        transport = DemoTransport(),
        options = SseOptions(baseDelay = Duration.ZERO, maxDelay = Duration.ZERO),
    )
    val events = client
        .events(SseRequest(url = "http://127.0.0.1:8080/stream"))
        .toList()
    println(events.map { it.data })
}
```

The flow is cold: no connection is opened before it is collected, and collecting it twice opens the
stream twice. The second `open` call carries `lastEventId = "1"`, so the transport sends `Last-Event-ID: 1`
when it is `KtorSseTransport`.

### 3. Consume a real endpoint with Ktor

```kotlin
import io.github.trysac.kotlin_sse_resume_client.KtorSseTransport
import io.github.trysac.kotlin_sse_resume_client.SseClient
import io.github.trysac.kotlin_sse_resume_client.SseRequest
import io.github.trysac.kotlin_sse_resume_client.chatDeltas
import io.ktor.client.HttpClient
import io.ktor.client.engine.mock.MockEngine
import io.ktor.client.engine.mock.respond
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.runBlocking

fun main() = runBlocking {
    val stream = """
        id: 1
        data: {"choices":[{"delta":{"content":"Hi"}}]}

        data: [DONE]
    """.trimIndent() + "\n\n"
    val client = HttpClient(MockEngine { respond(stream) })
    try {
        val deltas = SseClient(KtorSseTransport(client))
            .events(
                SseRequest(
                    url = "http://127.0.0.1/v1/chat/completions",
                    method = "POST",
                    headers = mapOf("Accept" to "text/event-stream"),
                    body = """{"model":"demo","stream":true}""",
                ),
            ).chatDeltas().toList()
        deltas.forEach(::println)
    } finally {
        client.close()
    }
}
```

`KtorSseTransport` reads the response body as bytes through its channel and emits it chunk by chunk;
it never collects the body into one string, and the connection is closed as soon as the collector is
cancelled. An answer whose status is not 2xx fails with an `IllegalStateException` that names the
status and is not retried. `io.ktor:ktor-client-core` is a runtime dependency of this module; the engine you use
(for example CIO, OkHttp or, as above, MockEngine in tests) is yours to add.

### 4. Chat chunks, tool calls and `[DONE]`

```kotlin
import io.github.trysac.kotlin_sse_resume_client.SseEvent
import io.github.trysac.kotlin_sse_resume_client.chatDeltas
import kotlinx.coroutines.flow.asFlow
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.runBlocking

private val CHUNKS = listOf(
    """{"choices":[{"delta":{"content":"Hel"}}]}""",
    """{"choices":[{"delta":{"content":"lo"}}]}""",
    """{"choices":[{"delta":{"tool_calls":[{"index":0,"id":"call_1","function":{"name":"get_weather","arguments":"{\"ci"}}]}}]}""",
    """{"choices":[{"delta":{"tool_calls":[{"index":0,"function":{"arguments":"ty\":\"X\"}"}}]}}]}""",
    """{"choices":[{"delta":{},"finish_reason":"tool_calls"}]}""",
    """[DONE]""",
)

fun main() = runBlocking {
    val deltas = CHUNKS.map { SseEvent(id = null, data = it, retryMillis = null) }.asFlow().chatDeltas().toList()
    println(deltas)
}
```

`chatDeltas()` returns a cold `Flow<ChatDelta>`. `ChatDelta.Text` carries one content fragment,
`ChatDelta.ToolCall(index, id, name, arguments)` is emitted complete once its parts are joined by
`index` and always before the matching `ChatDelta.Finish(reason)`, and a payload of `[DONE]` ends
the stream. Payloads that are blank or not a JSON object are ignored, so keep-alives stay harmless.

### 5. Limits and failures

```kotlin
import io.github.trysac.kotlin_sse_resume_client.EventTooLargeException
import io.github.trysac.kotlin_sse_resume_client.SseOptions
import io.github.trysac.kotlin_sse_resume_client.SseParser
import kotlin.time.Duration.Companion.seconds

fun main() {
    val options = SseOptions(maxEventBytes = 32, idleTimeout = 5.seconds)
    val parser = SseParser(options.maxEventBytes)
    try {
        parser.feed("data: ${"x".repeat(64)}\n\n".encodeToByteArray())
    } catch (e: EventTooLargeException) {
        println(e.message)
    }
}
```

The limit also covers a line that never ends. `SseClient` fails with `ResumeNotSupportedException`
when a cut stream cannot be resumed because its events carry no id.

## Design

One type per file, one responsibility per file:

| File | Holds |
|---|---|
| `SseEvent.kt` | `SseEvent(id, event = "message", data, retryMillis)` |
| `SseParser.kt` | `SseParser(maxEventBytes)` with `feed(bytes): List<SseEvent>` |
| `SseRequest.kt`, `SseTransport.kt` | The request record and the transport interface |
| `KtorSseTransport.kt` | The only file that imports Ktor |
| `SseClient.kt`, `SseOptions.kt`, `RetryPolicy.kt` | The reconnect loop, its knobs and its backoff |
| `ChatDelta.kt`, `ChatDeltas.kt` | The chat adapter |
| `EventTooLargeException.kt`, `ResumeNotSupportedException.kt` | The two documented failures |

`SseClient` keeps the ids it already passed on in a set and drops a repeated one. It throws
`ResumeNotSupportedException` in exactly two cases: a cut after at least one event was passed on while
no `lastEventId` is known, and a first event without an id after a reconnection. Any other
`CancellationException` is rethrown. Two things count as a cut: an `IOException`, and a silence longer
than `idleTimeout`, measured while waiting for each chunk and never while your code handles an event.

## Testing story

Tested on the JVM only. There is no Android target, no device, no GPU and no real model. Tests use
a scripted `FakeTransport`, `runTest` with virtual time (no real waiting), jqwik properties for the
split and cut invariants, and Ktor `MockEngine` for the transport test. `RealServerResumeTest` is the
exception: it runs the CIO engine against a small server on `127.0.0.1` that cuts its answers, in real
time. No test touches the network beyond `127.0.0.1`, and no test calls a remote service.

## Limitations

- JVM only; nothing here is verified on Android, Node or the browser.
- Reading only: the client never sends events back to the server.
- The chat adapter understands OpenAI-compatible `choices[].delta` chunks; other shapes are ignored.
- The JSON reader is the dynamic `JsonElement` API, so a payload that starts with `{` but is not
  valid JSON propagates the `IllegalArgumentException` of the reader.
- `chatDeltas()` follows one choice: it stops at the first `finish_reason`, so do not request `n > 1`.
- An `IOException` thrown by your own collector is taken for a network cut; wrap it in another type.
- After the last attempt a silent server surfaces as `TimeoutCancellationException`.
- An event that carries only an `id` and no `data` is not passed on.
- No registry artifact: install from the repository, and if you publish a fork, do it from your own
  build after a dry run; this repository never uploads.

## How to verify

Run these from the repository root; `java scripts/Gradle.java <task>` runs the Gradle wrapper without
a shell, so the same commands work on Linux and Windows.

```shell
# 1. Fetch the locked dependencies
java scripts/Gradle.java dependencies

# 2. Unit and property tests (virtual time, no real waiting)
java scripts/Gradle.java test

# 3. Formatting and lint (ktlint, compiler warnings as errors, detekt)
java scripts/Gradle.java spotlessCheck
java scripts/Gradle.java testClasses detekt

# 4. Coverage report, threshold 80 % line coverage
java scripts/Gradle.java test koverHtmlReport
# then open build/reports/kover/html/index.html

# 5. The whole gate sequence: format, lint, Semgrep, tests, coverage,
#    docs manifest, gitleaks and OSV-Scanner over the locked dependencies
java scripts/Check.java

# 6. Optional: the CI-only conformance tier (tests tagged @Tag("conformance"))
FABRICA_CI=1 java scripts/Gradle.java test
```

`java scripts/Check.java` stops at the first failing gate. Use `java scripts/Gradle.java
spotlessApply` before pushing if step 3 reports a formatting difference.

## License

MIT. Generic open-source project: no employer code, data, names or context; every example uses
fictitious data.
