package io.kinetiq.job.grpc;

import java.util.UUID;
import java.util.function.Supplier;

import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.StreamObserver;
import io.kinetiq.job.claim.ClaimJobHandler;
import io.kinetiq.job.complete.CompletePdfJobHandler;
import io.kinetiq.job.domain.FailureKind;
import io.kinetiq.job.fail.FailPdfJobHandler;
import io.kinetiq.job.renew.RenewPdfLeaseHandler;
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
    private final RenewPdfLeaseHandler renewals;
    private final FailPdfJobHandler failures;

    PdfWorkerAdapter(ClaimJobHandler claims, CompletePdfJobHandler completions,
                     RenewPdfLeaseHandler renewals, FailPdfJobHandler failures) {
        this.claims = claims;
        this.completions = completions;
        this.renewals = renewals;
        this.failures = failures;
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
    public void renewPdfLease(RenewPdfLeaseRequest request, StreamObserver<RenewPdfLeaseResponse> observer) {
        respond(observer, () -> {
            var owner = owner(request.getTenantId(), request.getJobId(), request.getFencingToken());
            boolean renewed = renewals.handle(owner.tenant(), owner.id(), owner.token());
            return RenewPdfLeaseResponse.newBuilder().setRenewed(renewed).build();
        });
    }

    @Override
    public void failPdfJob(FailPdfJobRequest request, StreamObserver<FailPdfJobResponse> observer) {
        respond(observer, () -> {
            var owner = owner(request.getTenantId(), request.getJobId(), request.getFencingToken());
            var kind = switch (request.getKind()) {
                case RETRYABLE -> FailureKind.RETRYABLE;
                case PERMANENT -> FailureKind.PERMANENT;
                default -> throw Status.INVALID_ARGUMENT.withDescription("Expected failure kind").asRuntimeException();
            };
            boolean accepted = failures.handle(owner.tenant(), owner.id(), owner.token(), kind);
            return FailPdfJobResponse.newBuilder().setAccepted(accepted).build();
        });
    }

    @Override
    public void completePdfJob(CompletePdfJobRequest request, StreamObserver<CompletePdfJobResponse> observer) {
        respond(observer, () -> {
            var owner = owner(request.getTenantId(), request.getJobId(), request.getFencingToken());
            int pages = request.getPageCount();
            if (pages < 1) {
                throw Status.INVALID_ARGUMENT.withDescription("Page count must be positive").asRuntimeException();
            }
            var result = completions.handle(owner.tenant(), owner.id(), owner.token(), pages);
            return CompletePdfJobResponse.newBuilder()
                    .setOutcome(switch (result) {
                        case ACCEPTED -> Outcome.ACCEPTED;
                        case ALREADY_ACCEPTED -> Outcome.ALREADY_ACCEPTED;
                        case NOT_APPLIED -> Outcome.NOT_APPLIED;
                    })
                    .build();
        });
    }

    private record Owner(UUID tenant, UUID id, long token) {}

    private static Owner owner(String tenant, String id, long token) {
        if (token < 1) {
            throw Status.INVALID_ARGUMENT.withDescription("Fencing token must be positive").asRuntimeException();
        }
        try {
            return new Owner(parseId(tenant), parseId(id), token);
        } catch (IllegalArgumentException invalid) {
            throw Status.INVALID_ARGUMENT.withDescription("Expected tenant and job UUIDs").asRuntimeException();
        }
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
        } catch (StatusRuntimeException invalid) {
            observer.onError(invalid);
            return;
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
