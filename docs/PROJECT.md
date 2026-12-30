# Project record

## Objective

A server-sent events client for Kotlin that survives cuts and never loses or repeats text

## Scope

- In scope: the public API documented in [README.md](../README.md), documented and tested.
- Out of scope: anything that needs dependencies or I/O without an accepted ADR.

## Timeline

| Date | Event |
|---|---|
| 2026-12-29 | A first self-hosted model wrote the project three times from the same specification; no attempt compiled or behaved as specified. |
| 2026-12-29 | A larger self-hosted model wrote it again, from an empty repository. It compiled, but tests kept failing after seven fix rounds. |
| 2026-12-29 | The design was corrected (see below) and the same model continued from its own code. All gates passed at fix round 2. |
| 2026-12-29 | Hand review: code, tests and documentation corrected by hand, all gates run again. |

## How it was built

This repository is a trial of what a self-hosted open-weights model can deliver on a rented GPU. The code was written
by the model from a written specification with a fixed design; the gates are the ones in `scripts/Check.java`.

| | First model | Second model (this code) |
|---|---|---|
| Weights | `QuantTrio/Qwen3-Coder-30B-A3B-Instruct-AWQ` | `Qwen/Qwen4-35B-A3B-FP8` |
| Revision | `c58857a7f41c0920f73d1b56678640f9c02017d7` | `96ea0a8503cae69ab63ba4710bce595e50d2998e` |
| Quantization | AWQ, 4 bit | FP8 |
| Server | vLLM 0.36.0 | vLLM 0.36.0 |
| Card | NVIDIA A40 or RTX A6000, 48 GB | NVIDIA RTX PRO 6000 Blackwell Server Edition, 96 GB |
| Requests with usage | 390 | 262 |
| Input tokens (cached) | 4,278,634 (3,614,784) | 8,262,827 (6,166,784) |
| Output tokens | 194,268 | 571,647 |

### Corrections made outside the model

- Design: the specification asked for the `timeout` flow operator as silence limit. That operator can drop the last
  fragment before a cut, so the resumed text lost a piece. The replacement waits for each fragment separately.
- The self-hosted model did not finish this project alone. After its gates were green, a separate AI coding assistant
  session corrected the code, the tests and the documentation by hand (+381/-64 lines, about 60 minutes):
  - An HTTP error status now fails with its code. Before, the body of an error answer was read as a stream.
  - The byte limit now also stops a line that never ends.
  - A cut could be taken for the normal end of the answer, so text was lost without an error. Ktor reports "no more
    bytes" for both; the transport now checks why the body closed. The tests with a mock engine did not show it. A test
    against a real local server did, in 1 of 3 runs, and a direct test now reproduces it every time.
  - Three README examples were wrong; two did not compile. All five were then compiled and run.
  - Documentation claims that did not match the code were corrected.
- The independent review by a model, which normally follows green gates, was **not** run. The hand review replaced it.

## Effort metrics

Measured values only, for all attempts together. The cost is this project's share of each GPU rental, start-up and
waiting included, by its share of the output tokens of that rental.

| Metric | Value |
|---|---|
| Tokens (input / output) | 12,541,461 (9,781,568 cached) / 765,915 |
| Time outside the model | about 107 min on the design (upper bound, shared with other work) and about 60 min on the hand fix |
| Cost (USD) | about 6.27, GPU rental |
| Tests | 60 |
| Line coverage | 96.85 % |
| Fix rounds of the last attempt | 2 |
