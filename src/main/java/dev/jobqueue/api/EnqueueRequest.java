package dev.jobqueue.api;

import dev.jobqueue.core.NewJob;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.PositiveOrZero;
import jakarta.validation.constraints.Size;

import java.time.Duration;
import java.util.Map;

public record EnqueueRequest(
        @NotBlank @Size(max = 200) String type,
        Map<String, Object> payload,
        @Size(max = 200) String queue,
        Integer priority,
        @Min(1) @Max(100) Integer maxAttempts,
        /* Run no earlier than this many seconds from now. */
        @PositiveOrZero Double delaySeconds,
        @Size(max = 500) String idempotencyKey) {

    NewJob toNewJob() {
        Duration delay = delaySeconds == null ? null : Duration.ofNanos((long) (delaySeconds * 1_000_000_000L));
        return new NewJob(type, payload, queue, priority, maxAttempts, delay, idempotencyKey);
    }
}
