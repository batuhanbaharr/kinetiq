package io.kinetiq.job.submit;

import java.util.UUID;

import io.kinetiq.job.domain.Job;
import io.kinetiq.job.domain.JobRepository;
import io.kinetiq.job.domain.JobStatus;
import io.kinetiq.job.domain.Submission;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class SubmitJobHandlerTest {
    private final JobRepository jobs = mock(JobRepository.class);
    private final SubmitJobHandler handler = new SubmitJobHandler(jobs);
    private final SubmitJobCommand command = new SubmitJobCommand(UUID.randomUUID(), "retry", "sample-pdf");

    @Test
    void returnsThePersistedJobForAMatchingSubmission() {
        Job winner = new Job(UUID.randomUUID(), command.tenant(), "sample-pdf", JobStatus.QUEUED, null, null);
        when(jobs.insertOrGet(command.tenant(), "retry", "sample-pdf")).thenReturn(new Submission(winner, true));

        assertThat(handler.handle(command)).isSameAs(winner);
    }

    @Test
    void rejectsAKeyAlreadyBoundToAnotherFixture() {
        Job winner = new Job(UUID.randomUUID(), command.tenant(), "sample-image", JobStatus.QUEUED, null, null);
        when(jobs.insertOrGet(command.tenant(), "retry", "sample-pdf")).thenReturn(new Submission(winner, false));

        assertThatThrownBy(() -> handler.handle(command)).isInstanceOf(IdempotencyConflict.class);
    }
}
