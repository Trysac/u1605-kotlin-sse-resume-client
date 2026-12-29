# Transport is an interface, resumption is explicit, and every Ktor type stays in one file

Status: accepted (reviewed by hand on 2026-12-29)

## Context

Streamed answers must survive network cuts without losing or duplicating text, while the library stays testable without a network and free of a hidden dependency on Ktor.

## Decision

`SseTransport` is a one-function cold `Flow<ByteArray>` interface; `KtorSseTransport` is the only file importing Ktor and streams via `bodyAsChannel().readAvailable` so no body is ever read as one text. `SseParser` works on bytes, ending lines at LF/CR/CRLF and decoding UTF-8 only for complete lines, so any chunk boundary is safe. `SseClient` reconnects with capped exponential backoff plus jitter from an injected `Random`, honours the server `retry`, sends `Last-Event-ID`, resets its attempt counter on each event, drops repeated ids and throws `ResumeNotSupportedException` rather than guessing when resumption is impossible; the silence limit is a `withTimeout(idleTimeout)` around the wait for each chunk, because the `timeout` flow operator lost the last chunk before a cut; its `TimeoutCancellationException` is treated as a cut while other cancellations propagate. A status other than 2xx is an `IllegalStateException` and is not retried.

## Consequences

Continuity is guaranteed only when the server supports `Last-Event-ID`; callers get a hard error instead of duplicated or missing text, and the whole retry logic is testable with a fake transport and virtual time.
