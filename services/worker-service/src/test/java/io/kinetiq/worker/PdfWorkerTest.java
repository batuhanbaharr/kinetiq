package io.kinetiq.worker;

import java.io.IOException;
import java.time.Duration;
import java.util.concurrent.*;

import io.grpc.Context;
import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.stub.StreamObserver;
import io.kinetiq.worker.v1.*;
import io.kinetiq.worker.v1.CompletePdfJobResponse.Outcome;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import static org.junit.jupiter.api.Assertions.*;

class PdfWorkerTest extends PdfWorkerServiceGrpc.PdfWorkerServiceImplBase {
    private Server server;
    private ManagedChannel channel;
    private PdfWorker worker;
    private final ClaimedPdfJob job = ClaimedPdfJob.newBuilder()
            .setTenantId("9cfaf222-e08c-443c-b528-868f91c20542")
            .setJobId("d98afaca-d092-47a2-808a-6829dd1ef867")
            .setFixtureId("sample-pdf").setFencingToken(5_000_000_000L).build();
    private ClaimPdfJobResponse claim = ClaimPdfJobResponse.newBuilder().setJob(job).build();
    private Outcome outcome = Outcome.ACCEPTED;
    private final CountDownLatch processing = new CountDownLatch(1);
    private final CountDownLatch renewals = new CountDownLatch(2);
    private boolean lost;
    private boolean uncertain;
    private RenewPdfLeaseRequest renewal;
    private boolean renewalBounded;
    private boolean loseClaim;
    private int claims;
    private FailPdfJobRequest failure;
    private boolean acceptFailure = true;
    private boolean failureBounded;
    private int reports;
    private CompletePdfJobRequest lostReport;
    private int lostResponses;
    private CompletePdfJobRequest report;
    private boolean claimBounded;
    private boolean completionBounded;

    @BeforeEach
    void start() throws IOException {
        String name = InProcessServerBuilder.generateName();
        server = InProcessServerBuilder.forName(name).directExecutor().addService(this).build().start();
        channel = InProcessChannelBuilder.forName(name).directExecutor().disableRetry().build();
        worker = new PdfWorker(PdfWorkerServiceGrpc.newBlockingStub(channel));
    }

    @AfterEach
    void stop() {
        channel.shutdownNow();
        server.shutdownNow();
    }

    @Override
    public void claimPdfJob(ClaimPdfJobRequest request, StreamObserver<ClaimPdfJobResponse> observer) {
        claims++;
        claimBounded = hasDeadline();
        if (loseClaim) {
            observer.onError(Status.UNAVAILABLE.asRuntimeException());
            return;
        }
        observer.onNext(claim);
        observer.onCompleted();
    }

    @Override
    public void renewPdfLease(RenewPdfLeaseRequest request, StreamObserver<RenewPdfLeaseResponse> observer) {
        if (lost || uncertain) {
            try {
                assertTrue(processing.await(5, TimeUnit.SECONDS));
            } catch (InterruptedException interrupted) {
                throw new AssertionError(interrupted);
            }
        }
        renewal = request;
        renewalBounded = hasDeadline();
        renewals.countDown();
        if (uncertain) {
            observer.onError(Status.UNAVAILABLE.asRuntimeException());
            return;
        }
        observer.onNext(RenewPdfLeaseResponse.newBuilder().setRenewed(!lost).build());
        observer.onCompleted();
    }

    @Override
    public void failPdfJob(FailPdfJobRequest request, StreamObserver<FailPdfJobResponse> observer) {
        failure = request;
        failureBounded = hasDeadline();
        observer.onNext(FailPdfJobResponse.newBuilder().setAccepted(acceptFailure).build());
        observer.onCompleted();
    }

    @Override
    public void completePdfJob(CompletePdfJobRequest request, StreamObserver<CompletePdfJobResponse> observer) {
        reports++;
        if (reports <= lostResponses) {
            lostReport = request;
            observer.onError(Status.DEADLINE_EXCEEDED.asRuntimeException());
            return;
        }
        report = request;
        completionBounded = hasDeadline();
        observer.onNext(CompletePdfJobResponse.newBuilder().setOutcome(outcome).build());
        observer.onCompleted();
    }

    private static boolean hasDeadline() {
        var deadline = Context.current().getDeadline();
        return deadline != null && deadline.timeRemaining(TimeUnit.MILLISECONDS) <= 5000;
    }

    @Test
    void reportsTwoPagesForClaimedTenantAndJob() throws Exception {
        assertTrue(worker.processNext());
        assertTrue(claimBounded);
        assertTrue(completionBounded);
        assertEquals(1, reports);
        assertEquals(job.getTenantId(), report.getTenantId());
        assertEquals(job.getJobId(), report.getJobId());
        assertEquals(job.getFencingToken(), report.getFencingToken());
        assertEquals(2, report.getPageCount());
    }

    @Test
    void timesAttemptsButExcludesEmptyPolls() throws Exception {
        var metrics = new SimpleMeterRegistry();
        worker = new PdfWorker(PdfWorkerServiceGrpc.newBlockingStub(channel), PdfWorker::countPages,
                Duration.ofSeconds(15), Duration.ofMinutes(15), metrics);
        assertTrue(worker.processNext());
        claim = ClaimPdfJobResponse.getDefaultInstance();
        assertFalse(worker.processNext());
        assertEquals(1, metrics.get("kinetiq.worker.attempts").counter().count());
        assertEquals(1, metrics.get("kinetiq.worker.processing").timer().count());
    }

    @Test
    void emptyQueueSignalsIdleWithoutCompletion() throws Exception {
        claim = ClaimPdfJobResponse.getDefaultInstance();
        assertFalse(worker.processNext());
        assertEquals(0, reports);
    }

    @Test
    void renewsUntilProcessingFinishes() throws Exception {
        worker = new PdfWorker(PdfWorkerServiceGrpc.newBlockingStub(channel), fixture -> {
            try {
                assertTrue(renewals.await(5, TimeUnit.SECONDS));
                return 2;
            } catch (InterruptedException e) {
                throw new AssertionError(e);
            }
        }, Duration.ofMillis(20), Duration.ofSeconds(10));

        assertTrue(worker.processNext());
        assertTrue(renewalBounded);
        assertEquals(job.getTenantId(), renewal.getTenantId());
        assertEquals(job.getJobId(), renewal.getJobId());
        assertEquals(job.getFencingToken(), renewal.getFencingToken());
        assertEquals(1, reports);
    }

    @ParameterizedTest
    @EnumSource(Abandonment.class)
    void interruptsUnfinishedProcessingAndNeverCompletes(Abandonment reason) throws Exception {
        lost = reason == Abandonment.LOST;
        uncertain = reason == Abandonment.UNCERTAIN;
        var stopped = new CountDownLatch(1);
        worker = blockedWorker(stopped, Duration.ofMillis(100), Duration.ofSeconds(1));

        if (uncertain) {
            assertThrows(StatusRuntimeException.class, worker::processNext);
        } else {
            assertThrows(IllegalStateException.class, worker::processNext);
        }
        assertTrue(stopped.await(5, TimeUnit.SECONDS));
        assertNull(failure);
        assertEquals(0, reports);
    }

    @Test
    void interruptingTheCoordinatorCancelsWorkWithoutReporting() throws Exception {
        var stopped = new CountDownLatch(1);
        worker = blockedWorker(stopped, Duration.ofSeconds(15), Duration.ofMinutes(1));

        var coordinator = new FutureTask<>(worker::processNext);
        var thread = Thread.ofPlatform().daemon().start(coordinator);
        try {
            assertTrue(processing.await(5, TimeUnit.SECONDS));
            thread.interrupt();
            var stoppedCall = assertThrows(ExecutionException.class, () -> coordinator.get(5, TimeUnit.SECONDS));
            assertInstanceOf(InterruptedException.class, stoppedCall.getCause());
            assertTrue(stopped.await(5, TimeUnit.SECONDS));
            assertNull(failure);
            assertEquals(0, reports);
        } finally {
            coordinator.cancel(true);
        }
    }

    private PdfWorker blockedWorker(CountDownLatch stopped, Duration interval, Duration limit) {
        return new PdfWorker(PdfWorkerServiceGrpc.newBlockingStub(channel), fixture -> {
            processing.countDown();
            try {
                new CountDownLatch(1).await(10, TimeUnit.SECONDS);
                throw new AssertionError("Expected cancellation");
            } catch (InterruptedException cancelled) {
                stopped.countDown();
                return 2;
            }
        }, interval, limit);
    }

    private enum Abandonment { LOST, UNCERTAIN, STALLED }

    @Test
    void missingTokenStopsBeforeCompletion() {
        claim = claim.toBuilder().setJob(job.toBuilder().clearFencingToken()).build();
        assertThrows(IllegalStateException.class, worker::processNext);
        assertEquals(0, reports);
    }

    @Test
    void unknownFixtureReportsPermanentFailure() throws Exception {
        claim = claim.toBuilder().setJob(job.toBuilder().setFixtureId("missing")).build();
        assertTrue(worker.processNext());
        assertEquals(FailPdfJobRequest.Kind.PERMANENT, failure.getKind());
        assertEquals(0, reports);
    }

    @Test
    void reportsReadFailureUsingTheClaimAndStopsOnRejection() throws Exception {
        worker = new PdfWorker(PdfWorkerServiceGrpc.newBlockingStub(channel), fixture -> {
            throw new IOException("transient read error");
        }, Duration.ofSeconds(1), Duration.ofSeconds(10));
        assertTrue(worker.processNext());
        assertTrue(failureBounded);
        assertEquals(FailPdfJobRequest.Kind.RETRYABLE, failure.getKind());
        assertEquals(job.getTenantId(), failure.getTenantId());
        assertEquals(job.getJobId(), failure.getJobId());
        assertEquals(job.getFencingToken(), failure.getFencingToken());
        acceptFailure = false;
        assertThrows(IllegalStateException.class, worker::processNext);
        assertEquals(0, reports);
    }

    @Test
    void confirmsTheExactReportAfterLosingTheFirstResponse() throws Exception {
        lostResponses = 1;
        outcome = Outcome.ALREADY_ACCEPTED;
        assertTrue(worker.processNext());
        assertEquals(2, reports);
        assertEquals(lostReport, report);
        assertEquals(1, claims);
    }

    @Test
    void stopsAfterOneUnconfirmedReplay() {
        lostResponses = 2;
        assertThrows(StatusRuntimeException.class, worker::processNext);
        assertEquals(2, reports);
    }

    @Test
    void uncertainClaimStopsWithoutReplay() {
        loseClaim = true;
        assertThrows(StatusRuntimeException.class, worker::processNext);
        assertEquals(1, claims);
        assertEquals(0, reports);
    }

    @ParameterizedTest
    @EnumSource(value = Outcome.class, names = {"NOT_APPLIED", "OUTCOME_UNSPECIFIED"})
    void onlyAcceptanceConfirmsSuccess(Outcome rejected) {
        outcome = rejected;
        assertThrows(IllegalStateException.class, worker::processNext);
        assertEquals(1, reports);
    }
}
