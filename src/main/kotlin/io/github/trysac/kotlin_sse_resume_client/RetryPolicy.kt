package io.github.trysac.kotlin_sse_resume_client

import kotlin.math.pow
import kotlin.random.Random
import kotlin.time.Duration
import kotlin.time.Duration.Companion.milliseconds

/**
 * The backoff wait between two connections of an [SseClient].
 *
 * The wait of a reconnection is the base wait plus a random part of up to half of that base, so a
 * group of streams that was cut together does not come back together. The base wait grows with
 * every failed attempt (`baseDelay * 2^attempt`), is capped by `maxDelay`, and is replaced by the
 * `retry` field of the last event when the server sent one. The random part comes from the
 * [Random] that the client was built with, so tests can make every wait reproducible.
 */
internal object RetryPolicy {
    /**
     * The largest exponent used for the doubling, so that `2^attempt` stays a finite number even
     * after very many failed attempts.
     */
    private const val MAX_SHIFT: Int = 62

    /**
     * Computes the wait before the reconnection that follows [attempt] failed attempts.
     *
     * @param attempt the number of reconnections already made on this stream, zero-based
     * @param lastRetry the `retry` field of the last event, when the server sent one; it replaces
     *   the exponential growth as the base wait
     * @param baseDelay the first wait, used when [attempt] is zero
     * @param maxDelay the largest wait; neither the growth nor the server's [lastRetry] exceeds it
     * @param random the source of the random part of the wait
     * @return the wait as the capped base plus up to half of it as a random part, never negative
     */
    internal fun delayFor(
        attempt: Int,
        lastRetry: Duration?,
        baseDelay: Duration,
        maxDelay: Duration,
        random: Random,
    ): Duration {
        val baseMillis = cap(attempt, lastRetry, baseDelay, maxDelay).inWholeMilliseconds
        if (baseMillis <= 0L) {
            return Duration.ZERO
        }
        val jitterLimit = baseMillis / 2L
        val jitter = if (jitterLimit <= 0L) 0L else random.nextLong(jitterLimit)
        val total =
            if (jitter > 0L && baseMillis > Long.MAX_VALUE - jitter) {
                Long.MAX_VALUE
            } else {
                baseMillis + jitter
            }
        return total.milliseconds
    }

    /**
     * Returns the base wait of one reconnection: the `retry` sent by the server when there is one,
     * the capped exponential growth otherwise.
     *
     * @param attempt the number of reconnections already made on this stream
     * @param lastRetry the `retry` field of the last event, when the server sent one
     * @param baseDelay the first wait, used when [attempt] is zero
     * @param maxDelay the largest wait of this stream
     * @return the base wait, at most [maxDelay]
     */
    private fun cap(
        attempt: Int,
        lastRetry: Duration?,
        baseDelay: Duration,
        maxDelay: Duration,
    ): Duration {
        if (maxDelay <= Duration.ZERO) {
            return Duration.ZERO
        }
        val base =
            if (lastRetry != null && lastRetry > Duration.ZERO) {
                lastRetry
            } else {
                growth(attempt, baseDelay, maxDelay)
            }
        return if (base > maxDelay) maxDelay else base
    }

    /**
     * Returns `baseDelay * 2^attempt`, never more than [maxDelay].
     *
     * @param attempt the number of reconnections already made on this stream
     * @param baseDelay the wait of the first reconnection
     * @param maxDelay the largest wait, the growth stops at it
     * @return the doubled wait, capped by [maxDelay]
     */
    private fun growth(
        attempt: Int,
        baseDelay: Duration,
        maxDelay: Duration,
    ): Duration {
        val baseMillis = baseDelay.inWholeMilliseconds
        if (baseMillis <= 0L) {
            return Duration.ZERO
        }
        val exponent = attempt.coerceAtLeast(0).coerceAtMost(MAX_SHIFT).toDouble()
        val doubled = baseMillis.toDouble() * 2.0.pow(exponent)
        val maxMillis = maxDelay.inWholeMilliseconds
        val millis =
            if (doubled >= maxMillis.toDouble()) {
                maxMillis
            } else {
                doubled.toLong().coerceAtLeast(0L)
            }
        return if (millis <= 0L) Duration.ZERO else millis.milliseconds
    }
}
