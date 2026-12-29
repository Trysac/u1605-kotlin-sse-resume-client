# kotlin-sse-resume-client

[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)
[![CI](https://github.com/Trysac/u1605-kotlin-sse-resume-client/actions/workflows/ci.yml/badge.svg)](https://github.com/Trysac/u1605-kotlin-sse-resume-client/actions/workflows/ci.yml)

A server-sent events client for Kotlin that survives cuts and never loses or repeats text

## Problem

Describe in two or three sentences the concrete problem this utility solves, who hits it, and what
they do today without it. Replace this paragraph when the first real feature lands.

## Install

Maven coordinates `io.github.trysac:kotlin-sse-resume-client`. Until it is published to Maven Central, clone
this repository next to your project and use it as a Gradle included build:

```kotlin
// settings.gradle.kts of your project
includeBuild("../u1605-kotlin-sse-resume-client")

// build.gradle.kts of your project
dependencies {
    implementation("io.github.trysac:kotlin-sse-resume-client")
}
```

Requires Java 21 or newer. No dependencies outside the Kotlin standard library.

## Usage

```kotlin
import io.github.trysac.kotlin_sse_resume_client.Text

// normalize trims surrounding whitespace and lower-cases the text.
val name = Text.normalize("  Hello World ") // "hello world"

// Blank input is rejected explicitly instead of returning an empty string.
Text.normalize("   ") // throws BlankInputException ("input is blank")
```

## Documentation

- [Architecture](docs/ARCHITECTURE.md) and [decisions](docs/decisions/)
- [Testing](docs/TESTING.md) and [security](docs/SECURITY.md)
- [Project record](docs/PROJECT.md) and [stack](docs/STACK.md)
- [Changelog](CHANGELOG.md) and [contributing guide](CONTRIBUTING.md)

## How to verify

Run `make ci` from the repository root. It runs the same gate as the factory and CI, and it must pass before a pull request.

## License

[MIT](LICENSE) (c) 2026 Miguel Gomez
