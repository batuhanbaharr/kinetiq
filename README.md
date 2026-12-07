# Kinetiq

Kinetiq is a greenfield distributed workload execution platform for asynchronous document and digital asset processing.

The repository currently contains the project baseline. The first planned service is a Java 21 Job Service built with Spring Boot and Maven. PostgreSQL will own durable job state and execution leases. Kafka will distribute lifecycle events, and Redis will support traffic management and caching.

Development follows GitHub Flow. Each change starts with an issue defining its scope, acceptance criteria, and tests. Use a dedicated branch with the issue number, Conventional Commits, and a pull request linked to the issue. Merge after review and successful CI checks.
