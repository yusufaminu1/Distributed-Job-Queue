package dev.jobqueue.api;

import dev.jobqueue.core.Job;
import dev.jobqueue.core.JobAttempt;
import dev.jobqueue.core.JobRepository;
import dev.jobqueue.core.JobStatus;
import jakarta.validation.Valid;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotEmpty;
import jakarta.validation.constraints.Size;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.validation.annotation.Validated;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

import java.net.URI;
import java.util.List;
import java.util.NoSuchElementException;

@RestController
@RequestMapping("/api/jobs")
@Validated
public class JobController {

    private final JobRepository repo;

    public JobController(JobRepository repo) {
        this.repo = repo;
    }

    public record BatchEnqueueRequest(@NotEmpty @Size(max = 10_000) List<@Valid EnqueueRequest> jobs) {
    }

    public record BatchEnqueueResponse(int requested, int created, List<Long> ids) {
    }

    public record JobDetail(Job job, List<JobAttempt> attempts) {
    }

    /** Enqueues one job. 201 if created; 200 with the existing job if the idempotency key was seen before. */
    @PostMapping
    public ResponseEntity<Job> enqueue(@Valid @RequestBody EnqueueRequest request) {
        JobRepository.EnqueueResult result = repo.enqueue(request.toNewJob());
        if (!result.created()) {
            return ResponseEntity.ok(result.job());
        }
        return ResponseEntity.created(URI.create("/api/jobs/" + result.job().id())).body(result.job());
    }

    @PostMapping("/batch")
    @ResponseStatus(HttpStatus.CREATED)
    public BatchEnqueueResponse enqueueBatch(@Valid @RequestBody BatchEnqueueRequest request) {
        List<Long> ids = repo.enqueueBatch(request.jobs().stream().map(EnqueueRequest::toNewJob).toList());
        return new BatchEnqueueResponse(request.jobs().size(), ids.size(), ids);
    }

    @GetMapping
    public List<Job> list(@RequestParam(required = false) JobStatus status,
                          @RequestParam(required = false) String queue,
                          @RequestParam(required = false) String type,
                          @RequestParam(required = false) Long before,
                          @RequestParam(defaultValue = "50") @Min(1) @Max(500) int limit) {
        return repo.list(status, queue, type, before, limit);
    }

    @GetMapping("/{id}")
    public JobDetail get(@PathVariable long id) {
        Job job = repo.findById(id).orElseThrow(() -> new NoSuchElementException("job " + id + " not found"));
        return new JobDetail(job, repo.attempts(id));
    }

    @PostMapping("/{id}/cancel")
    public Job cancel(@PathVariable long id) {
        Job job = repo.findById(id).orElseThrow(() -> new NoSuchElementException("job " + id + " not found"));
        if (!repo.cancel(id)) {
            throw new IllegalStateException("only PENDING jobs can be cancelled; job " + id + " is " + job.status());
        }
        return repo.findById(id).orElseThrow();
    }
}
