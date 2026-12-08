# Kinetiq

Kinetiq is a greenfield distributed workload execution platform for asynchronous document and digital asset processing.

The Job Service starts an HTTP server and exposes its Actuator health endpoint. Job submission and execution are planned.

## Build and test

From the repository root with JDK 21 installed, run:

```sh
./mvnw --batch-mode --no-transfer-progress clean verify
```

The wrapper downloads Maven on first use. The startup test runs the service on a loopback port and checks its health over HTTP.

## Run locally

```sh
java -jar services/job-service/target/job-service-0.1.0-SNAPSHOT.jar --server.address=127.0.0.1 --server.port=0
```

Read the assigned port from the Tomcat startup log. In a second terminal, replace `<port>` with that number:

```sh
curl -i 'http://127.0.0.1:<port>/actuator/health'
```

A healthy service returns HTTP 200 with an `UP` status. Press Ctrl-C in the service terminal to stop it.

## Development

Development follows GitHub Flow. Each change starts with an issue defining its scope, acceptance criteria, and tests. Use a dedicated branch with the issue number, Conventional Commits, and a pull request linked to the issue. Merge after review and successful CI checks.

Changes to `main` require a pull request that is up to date with `main` and passes `Java 21 Maven verify` from GitHub Actions. The rule applies to administrators and blocks force pushes and branch deletion. GitHub requires zero approving reviews for this solo-maintained repository. Administrators can edit the protection rule.
