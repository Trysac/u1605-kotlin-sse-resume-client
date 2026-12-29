package io.github.trysac.kotlin_sse_resume_client

/**
 * Signals that a cut stream cannot be continued without inventing continuity.
 *
 * It is thrown by [SseClient.events] in exactly two cases:
 * - the connection was cut after at least one event was already passed on, and the parser never
 *   received an `id` field, so `Last-Event-ID` cannot be sent on the reconnection;
 * - the first event of a reconnection carries no `id`, so the server did not confirm resumption.
 *
 * In both cases the client must not guess which events are missing: the flow fails with this
 * exception and the caller decides what to do with the partially received answer.
 */
public class ResumeNotSupportedException(
    message: String,
) : IllegalStateException(message) {
    /** Named factories for the two documented non-resumable cases. */
    public companion object {
        /**
         * Creates the exception for a cut after the first passed-on event while no event id is
         * known.
         *
         * @return the exception describing the missing `Last-Event-ID`
         */
        public fun cutWithoutKnownId(): ResumeNotSupportedException =
            ResumeNotSupportedException(
                "stream was cut after events were delivered but no event id is known; " +
                    "the server cannot resume and continuity would have to be invented",
            )

        /**
         * Creates the exception for the first event of a reconnection that carries no event id.
         *
         * @return the exception describing the unconfirmed resumption
         */
        public fun firstEventWithoutId(): ResumeNotSupportedException =
            ResumeNotSupportedException(
                "the first event after reconnection has no id; " +
                    "the server does not confirm resumption and continuity would have to be invented",
            )
    }
}
