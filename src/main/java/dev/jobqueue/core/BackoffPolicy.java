package dev.jobqueue.core;

import java.time.Duration;
import java.util.concurrent.ThreadLocalRandom;

/**
 * Exponential backoff with jitter: the ceiling for retry {@code n} is
 * {@code min(maxDelay, baseDelay * 2^(n-1))}, and jitter picks a point under it.
 * <ul>
 *   <li>{@code NONE}: exactly the ceiling. Deterministic, but every job that failed together retries together.</li>
 *   <li>{@code FULL}: uniform in [0, ceiling]. Spreads load best, but a retry can come almost immediately.</li>
 *   <li>{@code EQUAL}: ceiling/2 + uniform in [0, ceiling/2]. Spreads load and keeps a minimum wait.</li>
 * </ul>
 */
public record BackoffPolicy(Duration baseDelay, Duration maxDelay, Jitter jitter) {

    public enum Jitter { NONE, FULL, EQUAL }

    public BackoffPolicy {
        if (baseDelay.isNegative() || maxDelay.compareTo(baseDelay) < 0) {
            throw new IllegalArgumentException("need 0 <= baseDelay <= maxDelay");
        }
    }

    /** Ceiling of the delay after the given (1-based) failed attempt. */
    public Duration ceiling(int attempt) {
        if (attempt < 1) {
            throw new IllegalArgumentException("attempt must be >= 1");
        }
        long base = baseDelay.toMillis();
        long max = maxDelay.toMillis();
        int shift = Math.min(attempt - 1, 62);
        // Overflow-safe: stop doubling once we pass the cap.
        long ceiling = base == 0 ? 0 : (base > (max >> shift) ? max : Math.min(max, base << shift));
        return Duration.ofMillis(ceiling);
    }

    /** Delay before the next attempt, after the given (1-based) failed attempt. */
    public Duration delayFor(int attempt) {
        long ceiling = ceiling(attempt).toMillis();
        if (ceiling == 0) {
            return Duration.ZERO;
        }
        ThreadLocalRandom rnd = ThreadLocalRandom.current();
        long millis = switch (jitter) {
            case NONE -> ceiling;
            case FULL -> rnd.nextLong(ceiling + 1);
            case EQUAL -> ceiling / 2 + rnd.nextLong(ceiling / 2 + 1);
        };
        return Duration.ofMillis(millis);
    }
}
