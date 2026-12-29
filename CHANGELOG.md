# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project
adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added

- A resumable server-sent-events client (`SseParser`, `SseTransport`/`KtorSseTransport`, `SseClient` with backoff, jitter, `Last-Event-ID` and duplicate-id dropping) plus `chatDeltas()` for OpenAI-compatible chat streams

### Fixed

- A connection cut at the wrong moment is no longer taken for the end of the answer: `KtorSseTransport` now fails with the cause that closed the body, so the client resumes
