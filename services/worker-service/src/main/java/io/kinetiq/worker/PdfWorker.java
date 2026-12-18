package io.kinetiq.worker;

import java.io.IOException;
import java.util.concurrent.TimeUnit;

import io.kinetiq.worker.v1.ClaimPdfJobRequest;
import io.kinetiq.worker.v1.CompletePdfJobRequest;
import io.kinetiq.worker.v1.CompletePdfJobResponse.Outcome;
import io.kinetiq.worker.v1.PdfWorkerServiceGrpc.PdfWorkerServiceBlockingStub;
import org.apache.pdfbox.Loader;

final class PdfWorker {
    private final PdfWorkerServiceBlockingStub stub;

    PdfWorker(PdfWorkerServiceBlockingStub stub) {
        this.stub = stub;
    }

    boolean processNext() throws IOException {
        var claim = stub.withDeadlineAfter(5, TimeUnit.SECONDS)
                .claimPdfJob(ClaimPdfJobRequest.getDefaultInstance());
        if (!claim.hasJob()) {
            return false;
        }

        var job = claim.getJob();
        if (job.getFencingToken() < 1) {
            throw new IllegalStateException("Missing execution token for " + job.getJobId());
        }
        int pages = countPages(job.getFixtureId());
        var request = CompletePdfJobRequest.newBuilder()
                .setTenantId(job.getTenantId())
                .setJobId(job.getJobId())
                .setFencingToken(job.getFencingToken())
                .setPageCount(pages)
                .build();
        var outcome = stub.withDeadlineAfter(5, TimeUnit.SECONDS)
                .completePdfJob(request).getOutcome();
        if (outcome != Outcome.ACCEPTED) {
            throw new IllegalStateException("Completion for " + job.getJobId() + " returned " + outcome);
        }
        System.out.printf("Completed PDF job %s (%d pages)%n", job.getJobId(), pages);
        return true;
    }

    private static int countPages(String fixtureId) throws IOException {
        if (!"sample-pdf".equals(fixtureId)) {
            throw new IOException("Unknown PDF fixture: " + fixtureId);
        }
        try (var input = PdfWorker.class.getResourceAsStream("/sample-pdf.pdf")) {
            if (input == null) {
                throw new IOException("Missing sample-pdf.pdf");
            }
            try (var document = Loader.loadPDF(input.readAllBytes())) {
                int pages = document.getNumberOfPages();
                if (pages < 1) {
                    throw new IOException("PDF has no pages");
                }
                return pages;
            }
        }
    }
}
