package io.github.trysac.kotlin_sse_resume_client

/**
 * Raised when one event grows past the byte limit of its parser.
 *
 * `SseParser` counts the bytes of every line that belongs to the event still being collected and
 * raises this exception as soon as [sizeBytes] exceeds [maxEventBytes], instead of buffering an
 * unbounded amount of data from a server that never sends the terminating empty line. It extends
 * [IllegalArgumentException] because the limit is a caller supplied argument of the parser; the
 * usual cause is a buggy or hostile stream.
 *
 * @property maxEventBytes the byte limit configured on the parser
 * @property sizeBytes the number of bytes already collected when the limit was reached
 */
public class EventTooLargeException(
    public val maxEventBytes: Int,
    public val sizeBytes: Int,
) : IllegalArgumentException("event of $sizeBytes bytes exceeds $maxEventBytes bytes")
