package io.github.trysac.kotlin_sse_resume_client

import kotlin.time.Duration
import kotlin.time.Duration.Companion.ZERO
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds

/**
 * Tuning knobs of [SseClient].
 *
 * All limits are positive: `maxEventBytes` counts the bytes of a single event, the durations are
 * compared against each other where the pairing matters. An invalid combination is rejected by the
 * constructor with an [IllegalArgumentException], so an `SseOptions` instance that exists can be
 * used as it is.
 *
 * @property maxEventBytes the largest size in bytes of one event, before the empty line that ends it
 * @property idleTimeout how long silence between two bytes of a connection may last before the
 *   connection is treated as cut and reconnected
 * @property maxAttempts how many reconnections are made for one connection before the error is
 *   propagated to the collector
 * @property baseDelay the first backoff wait between two connections
 * @property maxDelay the largest backoff wait, the exponential growth is capped by it
 */
public data class SseOptions(
    /** The largest size in bytes of one event, before the empty line that ends it. */
    val maxEventBytes: Int = DEFAULT_MAX_EVENT_BYTES,
    /** How long silence on a connection may last before it is treated as cut. */
    val idleTimeout: Duration = DEFAULT_IDLE_TIMEOUT,
    /** How many reconnections are made before the error is propagated. */
    val maxAttempts: Int = DEFAULT_MAX_ATTEMPTS,
    /** The first backoff wait between two connections. */
    val baseDelay: Duration = DEFAULT_BASE_DELAY,
    /** The largest backoff wait, the exponential growth is capped by it. */
    val maxDelay: Duration = DEFAULT_MAX_DELAY,
) {
    init {
        require(maxEventBytes > 0) { "maxEventBytes must be positive, was $maxEventBytes" }
        require(idleTimeout > ZERO) { "idleTimeout must be positive, was $idleTimeout" }
        require(maxAttempts >= 0) { "maxAttempts must not be negative, was $maxAttempts" }
        require(baseDelay >= ZERO) { "baseDelay must not be negative, was $baseDelay" }
        require(maxDelay >= ZERO) { "maxDelay must not be negative, was $maxDelay" }
        require(baseDelay <= maxDelay) {
            "baseDelay ($baseDelay) must not exceed maxDelay ($maxDelay)"
        }
    }

    /** Constants of [SseOptions]: the default payload limit and the bounds of its limits. */
    public companion object {
        /** The default largest event size in bytes, 1 MiB. */
        public const val DEFAULT_MAX_EVENT_BYTES: Int = 1 shl 20

        /** The default silence limit of a connection, 30 seconds. */
        public val DEFAULT_IDLE_TIMEOUT: Duration = 30.seconds

        /** The default number of reconnections for one connection, 5. */
        public const val DEFAULT_MAX_ATTEMPTS: Int = 5

        /** The default first backoff wait, 250 milliseconds. */
        public val DEFAULT_BASE_DELAY: Duration = 250.milliseconds

        /** The default largest backoff wait, 30 seconds. */
        public val DEFAULT_MAX_DELAY: Duration = 30.seconds
    }
}
