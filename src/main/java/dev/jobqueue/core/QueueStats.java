package dev.jobqueue.core;

import java.time.Instant;
import java.util.List;
import java.util.Map;

public record QueueStats(
        Map<JobStatus, Long> byStatus,
        List<QueueRow> queues,
        long succeededLastMinute,
        long failedAttemptsLastMinute,
        double throughputPerSecond,
        Double oldestPendingAgeSeconds,
        List<WorkerInfo> workers) {

    public record QueueRow(String queue, JobStatus status, long count) {
    }

    public record WorkerInfo(String id, String hostname, String queues, int concurrency,
                             Instant startedAt, Instant lastHeartbeat, long runningJobs) {
    }
}
