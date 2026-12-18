package io.kinetiq.job.grpc;

import java.util.UUID;
import java.util.function.Supplier;

import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import io.kinetiq.job.claim.ClaimJobHandler;
import io.kinetiq.job.complete.CompletePdfJobHandler;
import io.kinetiq.worker.v1.*;
import io.kinetiq.worker.v1.CompletePdfJobResponse.Outcome;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.stereotype.Component;
import org.springframework.transaction.CannotCreateTransactionException;
import org.springframework.transaction.TransactionSystemException;

@Component
class PdfWorkerAdapter extends PdfWorkerServiceGrpc.PdfWorkerServiceImplBase {
    private static final Logger LOG = LoggerFactory.getLogger(PdfWorkerAdapter.class);

    private final ClaimJobHandler claims;
    private final CompletePdfJobHandler completions;

    PdfWorkerAdapter(ClaimJobHandler claims, CompletePdfJobHandler completions) {
        this.claims = claims;
        this.completions = completions;
    }

    @Override
    public void claimPdfJob(ClaimPdfJobRequest request, StreamObserver<ClaimPdfJobResponse> observer) {
        respond(observer, () -> {
            var response = ClaimPdfJobResponse.newBuilder();
            claims.handlePdf().ifPresent(claim -> response.setJob(ClaimedPdfJob.newBuilder()
                    .setTenantId(claim.job().tenantId().toString())
                    .setJobId(claim.job().id().toString())
                    .setFixtureId(claim.job().fixtureId())
                    .setFencingToken(claim.fencingToken())));
            return response.build();
        });
    }

    @Override
    public void completePdfJob(CompletePdfJobRequest request, StreamObserver<CompletePdfJobResponse> observer) {
        UUID tenant;
        UUID id;
        try {
            tenant = parseId(request.getTenantId());
            id = parseId(request.getJobId());
        } catch (IllegalArgumentException invalid) {
            observer.onError(Status.INVALID_ARGUMENT.withDescription("Expected tenant and job UUIDs").asRuntimeException());
            return;
        }
        long token = request.getFencingToken();
        if (token < 1) {
            observer.onError(Status.INVALID_ARGUMENT.withDescription("Fencing token must be positive").asRuntimeException());
            return;
        }
        int pages = request.getPageCount();
        if (pages < 1) {
            observer.onError(Status.INVALID_ARGUMENT.withDescription("Page count must be positive").asRuntimeException());
            return;
        }

        respond(observer, () -> {
            boolean applied = completions.handle(tenant, id, token, pages);
            return CompletePdfJobResponse.newBuilder()
                    .setOutcome(applied ? Outcome.ACCEPTED : Outcome.NOT_APPLIED)
                    .build();
        });
    }

    private static UUID parseId(String value) {
        UUID id = UUID.fromString(value);
        if (!id.toString().equalsIgnoreCase(value)) {
            throw new IllegalArgumentException("Expected full UUID");
        }
        return id;
    }

    private static <T> void respond(StreamObserver<T> observer, Supplier<T> operation) {
        T response;
        try {
            response = operation.get();
        } catch (CannotCreateTransactionException | DataAccessResourceFailureException | TransactionSystemException failure) {
            LOG.error("PDF worker database unavailable", failure);
            observer.onError(Status.UNAVAILABLE.withDescription("Job storage unavailable").asRuntimeException());
            return;
        } catch (RuntimeException failure) {
            LOG.error("PDF worker request failed", failure);
            observer.onError(Status.INTERNAL.withDescription("Job operation failed").asRuntimeException());
            return;
        }
        observer.onNext(response);
        observer.onCompleted();
    }
}
