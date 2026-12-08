package dev.jobqueue;

import dev.jobqueue.core.BackoffPolicy;
import org.junit.jupiter.api.Test;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;

class BackoffPolicyTest {

    private static final Duration BASE = Duration.ofSeconds(1);
    private static final Duration MAX = Duration.ofMinutes(5);

    @Test
    void ceilingDoublesPerAttemptAndIsCapped() {
        BackoffPolicy p = new BackoffPolicy(BASE, MAX, BackoffPolicy.Jitter.NONE);
        assertThat(p.delayFor(1)).isEqualTo(Duration.ofSeconds(1));
        assertThat(p.delayFor(2)).isEqualTo(Duration.ofSeconds(2));
        assertThat(p.delayFor(3)).isEqualTo(Duration.ofSeconds(4));
        assertThat(p.delayFor(9)).isEqualTo(Duration.ofSeconds(256));
        assertThat(p.delayFor(10)).isEqualTo(MAX);
        assertThat(p.delayFor(1_000)).isEqualTo(MAX); // no overflow
    }

    @Test
    void fullJitterStaysWithinZeroAndCeiling() {
        BackoffPolicy p = new BackoffPolicy(BASE, MAX, BackoffPolicy.Jitter.FULL);
        for (int i = 0; i < 10_000; i++) {
            assertThat(p.delayFor(4)).isBetween(Duration.ZERO, Duration.ofSeconds(8));
        }
    }

    @Test
    void equalJitterKeepsAtLeastHalfTheCeiling() {
        BackoffPolicy p = new BackoffPolicy(BASE, MAX, BackoffPolicy.Jitter.EQUAL);
        for (int i = 0; i < 10_000; i++) {
            assertThat(p.delayFor(4)).isBetween(Duration.ofSeconds(4), Duration.ofSeconds(8));
        }
    }

    @Test
    void jitterActuallySpreadsRetries() {
        BackoffPolicy p = new BackoffPolicy(BASE, MAX, BackoffPolicy.Jitter.FULL);
        long distinct = java.util.stream.IntStream.range(0, 1_000).mapToObj(i -> p.delayFor(6)).distinct().count();
        assertThat(distinct).isGreaterThan(500);
    }
}
