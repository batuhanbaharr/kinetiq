package io.kinetiq.job.submit;

import java.util.UUID;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class SubmitJobCommandTest {
    private final UUID tenant = UUID.randomUUID();

    @Test
    void validatesOpaqueCaseSensitiveKeysWithoutTrimming() {
        assertThat(new SubmitJobCommand(tenant, "A_b.c-9", "sample-pdf").key()).isEqualTo("A_b.c-9");
        String longest = "x".repeat(128);
        assertThat(new SubmitJobCommand(tenant, longest, "sample-pdf").key()).isEqualTo(longest);
        for (String invalid : new String[]{null, "", " key", "a/b", "x".repeat(129)}) {
            assertThatThrownBy(() -> new SubmitJobCommand(tenant, invalid, "sample-pdf"))
                    .isInstanceOf(InvalidSubmission.class);
        }
    }

    @Test
    void onlyNamedFixturesAreValid() {
        assertThat(new SubmitJobCommand(tenant, "key", "sample-pdf").fixtureId()).isEqualTo("sample-pdf");
        assertThatThrownBy(() -> new SubmitJobCommand(tenant, "key", null)).isInstanceOf(InvalidSubmission.class);
        assertThatThrownBy(() -> new SubmitJobCommand(tenant, "key", "../sample-pdf"))
                .isInstanceOf(InvalidSubmission.class);
    }
}
