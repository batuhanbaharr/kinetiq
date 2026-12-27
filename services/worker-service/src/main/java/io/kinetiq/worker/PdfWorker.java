package io.kinetiq.worker;

import java.io.IOException;
import java.time.Duration;
import java.util.concurrent.*;

import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.kinetiq.worker.v1.*;
import io.kinetiq.worker.v1.CompletePdfJobResponse.Outcome;
import io.kinetiq.worker.v1.PdfWorkerServiceGrpc.PdfWorkerServiceBlockingStub;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.pdfbox.Loader;

final class PdfWorker {
    @FunctionalInterface
    interface PageCounter {
        int count(String fixtureId) throws IOException;
    }

    private final PdfWorkerServiceBlockingStub stub;
    private final PageCounter counter;
    private final Duration heartbeat;
    private final Duration timeLimit;

    private final Counter attempts, heartbeatFailures, renewals;
    private final Timer processing;

    PdfWorker(PdfWorkerServiceBlockingStub stub) {
        this(stub, PdfWorker::countPages, Duration.ofSeconds(15), Duration.ofMinutes(15));
    }

    PdfWorker(PdfWorkerServiceBlockingStub stub, PageCounter counter, Duration heartbeat, Duration timeLimit) {
        this(stub, counter, heartbeat, timeLimit, new SimpleMeterRegistry());
    }

    PdfWorker(PdfWorkerServiceBlockingStub stub, PageCounter counter, Duration heartbeat, Duration timeLimit,
              MeterRegistry registry) {
        attempts = registry.counter("kinetiq.worker.attempts");
        heartbeatFailures = registry.counter("kinetiq.worker.heartbeat.failures");
        renewals = registry.counter("kinetiq.worker.renewals");
        processing = Timer.builder("kinetiq.worker.processing").publishPercentileHistogram()
                .minimumExpectedValue(Duration.ofNanos(10_000)).maximumExpectedValue(timeLimit).register(registry);
        this.stub = stub;
        this.counter = counter;
        this.heartbeat = heartbeat;
        this.timeLimit = timeLimit;
    }

    boolean processNext() throws InterruptedException {
        var claim = stub.withDeadlineAfter(5, TimeUnit.SECONDS)
                .claimPdfJob(ClaimPdfJobRequest.getDefaultInstance());
        if (!claim.hasJob()) {
            return false;
        }

        var job = claim.getJob();
        if (job.getFencingToken() < 1) {
            throw new IllegalStateException("Missing execution token for " + job.getJobId());
        }
        attempts.increment();
        int pages;
        try {
            pages = process(job);
        } catch (ExecutionException failed) {
            var cause = failed.getCause();
            if (cause instanceof Error error) {
                throw error;
            }
            var kind = cause instanceof InvalidPdf
                    ? FailPdfJobRequest.Kind.PERMANENT : FailPdfJobRequest.Kind.RETRYABLE;
            reportFailure(job, kind);
            System.err.printf("PDF job %s failed (%s)%n", job.getJobId(), kind);
            return true;
        }
        var request = CompletePdfJobRequest.newBuilder()
                .setTenantId(job.getTenantId())
                .setJobId(job.getJobId())
                .setFencingToken(job.getFencingToken())
                .setPageCount(pages)
                .build();
        var outcome = complete(request);
        if (outcome != Outcome.ACCEPTED && outcome != Outcome.ALREADY_ACCEPTED) {
            throw new IllegalStateException("Completion for " + job.getJobId() + " returned " + outcome);
        }
        System.out.printf("Completed PDF job %s (%d pages)%n", job.getJobId(), pages);
        return true;
    }

    private void reportFailure(ClaimedPdfJob job, FailPdfJobRequest.Kind kind) {
        var request = FailPdfJobRequest.newBuilder()
                .setTenantId(job.getTenantId())
                .setJobId(job.getJobId())
                .setFencingToken(job.getFencingToken())
                .setKind(kind)
                .build();
        if (!stub.withDeadlineAfter(5, TimeUnit.SECONDS).failPdfJob(request).getAccepted()) {
            throw new IllegalStateException("Unconfirmed PDF failure for " + job.getJobId());
        }
    }

    private Outcome complete(CompletePdfJobRequest request) {
        try {
            return stub.withDeadlineAfter(5, TimeUnit.SECONDS).completePdfJob(request).getOutcome();
        } catch (StatusRuntimeException uncertain) {
            var code = uncertain.getStatus().getCode();
            if (code != Status.Code.UNAVAILABLE && code != Status.Code.DEADLINE_EXCEEDED) {
                throw uncertain;
            }
            // The first call may have committed. Retry once with the same token and result.
            return stub.withDeadlineAfter(5, TimeUnit.SECONDS).completePdfJob(request).getOutcome();
        }
    }

    private int process(ClaimedPdfJob job) throws ExecutionException, InterruptedException {
        var renewal = RenewPdfLeaseRequest.newBuilder()
                .setTenantId(job.getTenantId())
                .setJobId(job.getJobId())
                .setFencingToken(job.getFencingToken())
                .build();
        var work = new FutureTask<>(() -> counter.count(job.getFixtureId()));
        long start = System.nanoTime();
        Thread.ofPlatform().daemon().name("pdf-processing").start(work);
        try {
            while (true) {
                long remaining = remainingNanos(start);
                try {
                    int pages = work.get(Math.min(heartbeat.toNanos(), remaining), TimeUnit.NANOSECONDS);
                    remainingNanos(start);
                    return pages;
                } catch (TimeoutException pending) {
                    remainingNanos(start);
                    // The coordinator owns all RPCs and abandons the job if renewal is uncertain.
                    try {
                        if (!stub.withDeadlineAfter(5, TimeUnit.SECONDS).renewPdfLease(renewal).getRenewed()) {
                            throw new IllegalStateException("Lost PDF lease for " + job.getJobId());
                        }
                        renewals.increment();
                    } catch (RuntimeException failure) {
                        heartbeatFailures.increment();
                        throw failure;
                    }
                }
            }
        } catch (ExecutionException failed) {
            remainingNanos(start);
            throw failed;
        } finally {
            work.cancel(true);
            processing.record(System.nanoTime() - start, TimeUnit.NANOSECONDS);
        }
    }

    private long remainingNanos(long start) {
        long remaining = timeLimit.toNanos() - (System.nanoTime() - start);
        if (remaining <= 0) {
            throw new IllegalStateException("PDF processing exceeded " + timeLimit);
        }
        return remaining;
    }

    private static final class InvalidPdf extends IOException {
        InvalidPdf(String message) {
            super(message);
        }
    }

    static int countPages(String fixtureId) throws IOException {
        if (!"sample-pdf".equals(fixtureId)) {
            throw new InvalidPdf("Unknown PDF fixture: " + fixtureId);
        }
        try (var input = PdfWorker.class.getResourceAsStream("/sample-pdf.pdf")) {
            if (input == null) {
                throw new IOException("Missing sample-pdf.pdf");
            }
            try (var document = Loader.loadPDF(input.readAllBytes())) {
                int pages = document.getNumberOfPages();
                if (pages < 1) {
                    throw new InvalidPdf("PDF has no pages");
                }
                return pages;
            }
        }
    }
}
