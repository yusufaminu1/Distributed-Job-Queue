package dev.jobqueue.handlers;

import dev.jobqueue.core.Job;
import dev.jobqueue.worker.JobHandler;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

/** Logs the job's payload. The smallest possible handler, as an example. */
@Component
public class LogHandler implements JobHandler {

    private static final Logger log = LoggerFactory.getLogger(LogHandler.class);

    @Override
    public String type() {
        return "log";
    }

    @Override
    public void handle(Job job) {
        log.info("job {} (attempt {}): {}", job.id(), job.attempts(), job.payload());
    }
}
