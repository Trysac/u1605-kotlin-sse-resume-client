# Security notes

## Threat model

`io.github.trysac:kotlin-sse-resume-client` reads a stream from the server its caller names,
through the caller's own Ktor client; it opens nothing else. The main risks are:

- **Supply chain**: a compromised dependency, Gradle plugin or CI action. Mitigation: only
  coroutines, serialization and the Ktor client core at run time, every plugin and dependency pinned to an exact version in `build.gradle.kts`,
  every resolved configuration locked in `gradle.lockfile`, the Gradle distribution pinned by its
  SHA-256, OSV-Scanner over the locked library dependencies and over the whole lockfile in the
  gates, actions pinned by commit SHA, minimal workflow permissions.
- **Leaked secrets**: tokens committed by mistake. Mitigation: `gitleaks` runs in the local gates
  and in CI; `.env` files are git-ignored.
- **Insecure code**: command injection, unsafe deserialization, disabled TLS verification.
  Mitigation: detekt and the Kotlin compiler with warnings as errors, and the factory's Semgrep
  rules (`.semgrep/factory-rules.yml`, `nosemgrep` ignored); fix the code instead of silencing it.
- **Untrusted input**: a server may send an endless line or event, or go silent. Mitigation:
  `maxEventBytes` is checked on every byte, `idleTimeout` cuts a silent answer, retries are capped,
  and failures are explicit, documented exceptions; never deserialize untrusted bytes with `ObjectInputStream`;
  never start a shell with untrusted data.

## Publishing

Releases are git tags; publishing to Maven Central needs a namespace account and a signing key,
which are never stored in the repository.

To report a vulnerability, see [SECURITY.md](../SECURITY.md).
