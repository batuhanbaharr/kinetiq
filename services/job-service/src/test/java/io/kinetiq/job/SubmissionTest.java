package io.kinetiq.job;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.*;

class SubmissionTest {
    @Test
    void validatesOpaqueCaseSensitiveKeysWithoutTrimming() {
        assertThat(Submission.validKey("A_b.c-9")).isTrue();
        assertThat(Submission.validKey("x".repeat(128))).isTrue();
        for (String invalid : new String[]{null, "", " key", "a/b", "x".repeat(129)}) {
            assertThat(Submission.validKey(invalid)).isFalse();
        }
    }

    @Test
    void onlyNamedFixturesAreValid() {
        assertThat(new Submission("sample-pdf")).isEqualTo(new Submission("sample-pdf"));
        assertThatThrownBy(() -> new Submission(null)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new Submission("../sample-pdf")).isInstanceOf(IllegalArgumentException.class);
    }
}
