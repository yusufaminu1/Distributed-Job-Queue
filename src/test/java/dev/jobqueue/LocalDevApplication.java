package dev.jobqueue;

import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import org.springframework.boot.SpringApplication;

/**
 * Runs the app with no Docker and no installed Postgres: starts an embedded
 * PostgreSQL on port 54320 (data is discarded on exit) and the app on 8080.
 *
 * <pre>
 * ./mvnw spring-boot:test-run -Dspring-boot.run.main-class=dev.jobqueue.LocalDevApplication
 * </pre>
 *
 * More worker processes can then join from other terminals:
 * <pre>
 * java -jar target/jobqueue-1.0.0.jar --server.port=0 \
 *   --spring.datasource.url=jdbc:postgresql://localhost:54320/postgres \
 *   --spring.datasource.username=postgres --spring.datasource.password=postgres
 * </pre>
 */
public class LocalDevApplication {

    public static void main(String[] args) throws Exception {
        EmbeddedPostgres pg = EmbeddedPostgres.builder()
                .setPort(Integer.getInteger("dev.postgres.port", 54320))
                .setServerConfig("max_connections", "300")
                .start();
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            try {
                pg.close();
            } catch (Exception ignored) {
                // best effort
            }
        }));
        System.setProperty("spring.datasource.url", pg.getJdbcUrl("postgres", "postgres"));
        System.setProperty("spring.datasource.username", "postgres");
        System.setProperty("spring.datasource.password", "postgres");
        SpringApplication.run(JobQueueApplication.class, args);
    }
}
