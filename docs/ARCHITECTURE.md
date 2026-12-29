# Architecture

## Purpose

`io.github.trysac:kotlin-sse-resume-client` is a Kotlin/JVM library: a server-sent events client
that survives cuts and never loses or repeats text.

## Shape

```text
caller code --> Flow<SseEvent>.chatDeltas() --> SseClient --> SseTransport <-- KtorSseTransport (Ktor)
                                                   |
                                                   +-- SseParser (bytes to events)
                                                   +-- RetryPolicy (backoff and jitter)
```

- **Public API**: `SseParser`, `SseEvent`, `SseRequest`, `SseOptions`, `SseClient`,
  `SseTransport`, `KtorSseTransport`, `ResumeNotSupportedException`, `EventTooLargeException`,
  `ChatDelta` and `chatDeltas`. `internal` and `private` declarations may change without a major
  version.
- **Layering**: one file per type and each responsibility in one place only. `SseParser` turns
  byte chunks into events, `SseClient` reconnects and deduplicates, `RetryPolicy` computes the
  backoff, and `ChatDeltas` adapts events to OpenAI-compatible chat answers. No Ktor type appears
  outside `KtorSseTransport.kt`; JSON is read with the dynamic `JsonElement` API because the
  serialization compiler plugin is not in the build.
- **Errors**: a cut after events were delivered without a resume id raises
  `ResumeNotSupportedException`, an event above `maxEventBytes` raises `EventTooLargeException`,
  and invalid input throws an `IllegalArgumentException`. The library never prints or exits.
- **Side effects**: only through the injected `SseTransport` and `Random`; `SseClient.events` is a
  cold `Flow<SseEvent>` and starts no coroutine or connection before it is collected.

## Quality contract

`scripts/Check.java` is the single definition of the gates; `fabrica.json` tells the factory and CI
how to run it. See [TESTING.md](TESTING.md).

## Decisions

Architecture decisions are recorded in [decisions/](decisions/) as numbered ADRs.