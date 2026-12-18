package io.kinetiq.worker;

import java.io.IOException;
import java.util.concurrent.TimeUnit;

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
    private boolean loseClaim;
    private int claims;
    private int reports;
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
    public void completePdfJob(CompletePdfJobRequest request, StreamObserver<CompletePdfJobResponse> observer) {
        reports++;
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
    void reportsTwoPagesForClaimedTenantAndJob() throws IOException {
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
    void emptyQueueSignalsIdleWithoutCompletion() throws IOException {
        claim = ClaimPdfJobResponse.getDefaultInstance();
        assertFalse(worker.processNext());
        assertEquals(0, reports);
    }

    @Test
    void missingTokenStopsBeforeCompletion() {
        claim = claim.toBuilder().setJob(job.toBuilder().clearFencingToken()).build();
        assertThrows(IllegalStateException.class, worker::processNext);
        assertEquals(0, reports);
    }

    @Test
    void unknownFixtureCannotProduceAReport() {
        claim = claim.toBuilder().setJob(job.toBuilder().setFixtureId("missing")).build();
        assertThrows(IOException.class, worker::processNext);
        assertEquals(0, reports);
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
