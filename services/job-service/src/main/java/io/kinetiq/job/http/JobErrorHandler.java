package io.kinetiq.job.http;

import java.io.IOException;

import io.kinetiq.job.domain.QueueFull;
import io.kinetiq.job.metrics.JobMetrics;
import io.kinetiq.job.submit.IdempotencyConflict;
import io.kinetiq.job.submit.InvalidSubmission;
import jakarta.servlet.http.HttpServletResponse;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.transaction.CannotCreateTransactionException;
import org.springframework.transaction.TransactionSystemException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

@RestControllerAdvice(basePackages = {"io.kinetiq.job.submit", "io.kinetiq.job.query"})
class JobErrorHandler {
    private final JobMetrics metrics;

    JobErrorHandler(JobMetrics metrics) {
        this.metrics = metrics;
    }

    @ExceptionHandler(QueueFull.class)
    ResponseEntity<Void> full() {
        metrics.rejectedSubmission();
        return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
                .header(HttpHeaders.RETRY_AFTER, "1").build();
    }

    @ExceptionHandler(InvalidSubmission.class)
    void invalid(InvalidSubmission failure, HttpServletResponse response) throws IOException {
        response.sendError(HttpServletResponse.SC_BAD_REQUEST, failure.getMessage());
    }

    @ExceptionHandler(IdempotencyConflict.class)
    ResponseEntity<Void> conflict() {
        return ResponseEntity.status(HttpStatus.CONFLICT).build();
    }

    @ExceptionHandler({CannotCreateTransactionException.class, DataAccessResourceFailureException.class,
            TransactionSystemException.class})
    ResponseEntity<Void> unavailable() {
        return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE).build();
    }
}
