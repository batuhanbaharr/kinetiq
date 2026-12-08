package io.kinetiq.job;

import java.util.Optional;
import java.util.UUID;

import org.springframework.jdbc.core.RowMapper;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;

@Service
class JobStore {
    private static final RowMapper<Job> JOB = (row, index) -> new Job(
            row.getObject("id", UUID.class), row.getString("fixture_id"), row.getString("state"));

    private final JdbcClient jdbc;

    JobStore(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    @Transactional(isolation = Isolation.READ_COMMITTED)
    public Job submit(UUID tenant, String key, Submission request) {
        var inserted = jdbc.sql("""
                INSERT INTO jobs (id, tenant_id, idempotency_key, fixture_id)
                VALUES (?, ?, ?, ?)
                ON CONFLICT (tenant_id, idempotency_key) DO NOTHING
                RETURNING id, fixture_id, state
                """).params(UUID.randomUUID(), tenant, key, request.fixtureId()).query(JOB).optional();
        if (inserted.isPresent()) {
            return inserted.get();
        }

        // A new READ COMMITTED statement can see the winner of a concurrent insert.
        var winner = jdbc.sql("""
                SELECT id, fixture_id, state FROM jobs WHERE tenant_id = ? AND idempotency_key = ?
                """).params(tenant, key).query(JOB).single();
        if (!winner.fixtureId().equals(request.fixtureId())) {
            throw new KeyConflict();
        }
        return winner;
    }

    Optional<Job> find(UUID tenant, UUID id) {
        return jdbc.sql("SELECT id, fixture_id, state FROM jobs WHERE tenant_id = ? AND id = ?")
                .params(tenant, id).query(JOB).optional();
    }

    static final class KeyConflict extends RuntimeException {}
}
