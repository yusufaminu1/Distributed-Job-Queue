package dev.jobqueue.config;

import dev.jobqueue.core.JobRepository;
import dev.jobqueue.worker.JobHandler;
import dev.jobqueue.worker.JobHandlerRegistry;
import dev.jobqueue.worker.Worker;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.SmartLifecycle;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.core.simple.JdbcClient;
import tools.jackson.databind.json.JsonMapper;

import java.util.List;

@Configuration(proxyBeanMethods = false)
public class JobQueueConfiguration {

    @Bean
    JobRepository jobRepository(JdbcClient jdbc, JsonMapper json, JobQueueProperties props) {
        return new JobRepository(jdbc, json, props.defaultMaxAttempts());
    }

    @Bean
    JobHandlerRegistry jobHandlerRegistry(List<JobHandler> handlers) {
        return new JobHandlerRegistry(handlers);
    }

    /** Runs a worker in this process unless {@code jobqueue.worker.enabled=false} (API-only nodes). */
    @Bean
    @ConditionalOnProperty(name = "jobqueue.worker.enabled", havingValue = "true", matchIfMissing = true)
    WorkerLifecycle workerLifecycle(JobRepository repo, JobHandlerRegistry handlers, JobQueueProperties props,
                                    MeterRegistry meters) {
        return new WorkerLifecycle(new Worker(repo, handlers, props.retry().toPolicy(), props.worker(),
                props.retention(), meters));
    }

    /** Starts the worker once the context is up and stops it before the DataSource closes. */
    static final class WorkerLifecycle implements SmartLifecycle {

        private final Worker worker;
        private volatile boolean running;

        WorkerLifecycle(Worker worker) {
            this.worker = worker;
        }

        @Override
        public void start() {
            worker.start();
            running = true;
        }

        @Override
        public void stop() {
            worker.close();
            running = false;
        }

        @Override
        public boolean isRunning() {
            return running;
        }

        // Lifecycle beans are stopped before singletons are destroyed, so the DataSource
        // is still open while the worker finishes in-flight jobs and releases leases.
    }
}
