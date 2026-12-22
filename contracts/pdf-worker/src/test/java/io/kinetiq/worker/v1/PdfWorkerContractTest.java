package io.kinetiq.worker.v1;

import com.google.protobuf.InvalidProtocolBufferException;
import io.grpc.MethodDescriptor.MethodType;
import io.kinetiq.worker.v1.CompletePdfJobResponse.Outcome;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class PdfWorkerContractTest {
    @Test
    void exposesVersionedUnaryMethods() {
        var claim = PdfWorkerServiceGrpc.getClaimPdfJobMethod();
        var complete = PdfWorkerServiceGrpc.getCompletePdfJobMethod();

        assertEquals("kinetiq.worker.v1.PdfWorkerService/ClaimPdfJob", claim.getFullMethodName());
        assertEquals("kinetiq.worker.v1.PdfWorkerService/CompletePdfJob", complete.getFullMethodName());
        assertEquals(MethodType.UNARY, PdfWorkerServiceGrpc.getRenewPdfLeaseMethod().getType());
        assertEquals(MethodType.UNARY, PdfWorkerServiceGrpc.getFailPdfJobMethod().getType());
        assertEquals(MethodType.UNARY, claim.getType());
        assertEquals(MethodType.UNARY, complete.getType());
    }

    @Test
    void distinguishesNoWorkFromAnAssignedJob() throws InvalidProtocolBufferException {
        assertFalse(ClaimPdfJobResponse.parseFrom(new byte[0]).hasJob());

        var job = ClaimedPdfJob.newBuilder()
                .setTenantId("9cfaf222-e08c-443c-b528-868f91c20542")
                .setJobId("d98afaca-d092-47a2-808a-6829dd1ef867")
                .setFixtureId("sample-pdf")
                .setFencingToken(5_000_000_000L)
                .build();
        var response = ClaimPdfJobResponse.newBuilder().setJob(job).build();
        var claim = ClaimPdfJobResponse.parseFrom(response.toByteArray());

        assertTrue(claim.hasJob());
        assertEquals(job, claim.getJob());
    }

    @Test
    void preservesIdentityAndPageCountInACompletionReport() throws InvalidProtocolBufferException {
        var report = CompletePdfJobRequest.newBuilder()
                .setTenantId("9cfaf222-e08c-443c-b528-868f91c20542")
                .setJobId("d98afaca-d092-47a2-808a-6829dd1ef867")
                .setPageCount(7)
                .setFencingToken(5_000_000_000L)
                .build();

        assertEquals(report, CompletePdfJobRequest.parseFrom(report.toByteArray()));
    }

    @Test
    void decodesV1OutcomesWithoutTreatingMissingOrUnknownValuesAsSuccess() throws InvalidProtocolBufferException {
        assertEquals(Outcome.OUTCOME_UNSPECIFIED, CompletePdfJobResponse.parseFrom(new byte[0]).getOutcome());
        assertEquals(Outcome.ACCEPTED, CompletePdfJobResponse.parseFrom(new byte[]{8, 1}).getOutcome());
        assertEquals(Outcome.NOT_APPLIED, CompletePdfJobResponse.parseFrom(new byte[]{8, 2}).getOutcome());
        assertEquals(Outcome.ALREADY_ACCEPTED, CompletePdfJobResponse.parseFrom(new byte[]{8, 3}).getOutcome());
        assertEquals(Outcome.UNRECOGNIZED, CompletePdfJobResponse.parseFrom(new byte[]{8, 99}).getOutcome());
    }
}
