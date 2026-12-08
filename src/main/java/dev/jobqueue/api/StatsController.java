package dev.jobqueue.api;

import dev.jobqueue.core.JobRepository;
import dev.jobqueue.core.QueueStats;
import dev.jobqueue.worker.JobHandlerRegistry;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.Set;
import java.util.TreeSet;

@RestController
@RequestMapping("/api")
public class StatsController {

    private final JobRepository repo;
    private final JobHandlerRegistry handlers;

    public StatsController(JobRepository repo, JobHandlerRegistry handlers) {
        this.repo = repo;
        this.handlers = handlers;
    }

    /** Job counts per status and queue, last-minute throughput, queue lag and live workers. */
    @GetMapping("/stats")
    public QueueStats stats() {
        return repo.stats();
    }

    /** Job types this process has handlers for. */
    @GetMapping("/handlers")
    public Set<String> handlers() {
        return new TreeSet<>(handlers.types());
    }
}
