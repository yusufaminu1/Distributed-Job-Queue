package dev.jobqueue.api;

import dev.jobqueue.core.Job;
import dev.jobqueue.core.JobRepository;
import dev.jobqueue.core.JobStatus;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import org.springframework.validation.annotation.Validated;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;

/** The dead-letter queue: jobs that ran out of attempts or failed permanently, kept for inspection and replay. */
@RestController
@RequestMapping("/api/dead-letter")
@Validated
public class DeadLetterController {

    private final JobRepository repo;

    public DeadLetterController(JobRepository repo) {
        this.repo = repo;
    }

    @GetMapping
    public List<Job> list(@RequestParam(required = false) String queue,
                          @RequestParam(required = false) String type,
                          @RequestParam(required = false) Long before,
                          @RequestParam(defaultValue = "50") @Min(1) @Max(500) int limit) {
        return repo.list(JobStatus.DEAD, queue, type, before, limit);
    }

    /** Sends one dead job back to the queue with {@code additionalAttempts} more tries. */
    @PostMapping("/{id}/replay")
    public Job replay(@PathVariable long id,
                      @RequestParam(defaultValue = "3") @Min(1) @Max(100) int additionalAttempts) {
        Job job = repo.findById(id).orElseThrow(() -> new NoSuchElementException("job " + id + " not found"));
        if (!repo.replayDead(id, additionalAttempts)) {
            throw new IllegalStateException("only DEAD jobs can be replayed; job " + id + " is " + job.status());
        }
        return repo.findById(id).orElseThrow();
    }

    /** Replays every dead job (optionally of one queue), e.g. after fixing the bug that killed them. */
    @PostMapping("/replay")
    public Map<String, Integer> replayAll(@RequestParam(required = false) String queue,
                                          @RequestParam(defaultValue = "3") @Min(1) @Max(100) int additionalAttempts) {
        return Map.of("replayed", repo.replayAllDead(queue, additionalAttempts));
    }
}
