package io.relaygate.control;

import io.relaygate.control.repo.ControlRepository;
import io.relaygate.control.repo.ControlSchemaMigrator;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Verifies that pre-existing {@code rg_session} tables created without {@code source} and
 * {@code native_id} are migrated idempotently without data loss.
 */
class ControlSchemaMigratorTest {

    @Test
    void migratesLegacyRgSessionTableIdempotently() throws Exception {
        DriverManagerDataSource ds = new DriverManagerDataSource(
                "jdbc:h2:mem:rg_legacy_migrate;MODE=MySQL;DB_CLOSE_DELAY=-1", "sa", "");
        JdbcTemplate jdbc = new JdbcTemplate(ds);

        // Simulate legacy table created before desktop session metadata columns existed
        jdbc.execute("DROP TABLE IF EXISTS rg_session");
        jdbc.execute("""
                CREATE TABLE rg_session (
                    session_id VARCHAR(64) PRIMARY KEY,
                    device_id VARCHAR(64) NOT NULL,
                    owner_user_id VARCHAR(64) NOT NULL,
                    title VARCHAR(255) NOT NULL,
                    created_at BIGINT NOT NULL
                )
                """);
        jdbc.update("INSERT INTO rg_session (session_id, device_id, owner_user_id, title, created_at) VALUES (?, ?, ?, ?, ?)",
                "s-legacy", "mac-01", "alice", "Legacy Session", 1_000L);

        ControlSchemaMigrator migrator = new ControlSchemaMigrator(ds, jdbc);
        migrator.migrate();
        // Second invocation must be a safe no-op
        migrator.migrate();

        ControlRepository repo = new ControlRepository(jdbc);
        assertThat(repo.upsertSessionForOwner(new ControlRepository.SessionRecord(
                "codex-new1", "mac-01", "alice", "Desktop Codex", 2_000L, "codex_desktop", "th-99"))).isTrue();

        List<ControlRepository.SessionRecord> sessions = repo.listSessionsByOwner("alice", "mac-01");
        assertThat(sessions).hasSize(2);
        assertThat(sessions).anySatisfy(s -> {
            assertThat(s.sessionId()).isEqualTo("s-legacy");
            assertThat(s.source()).isNull();
            assertThat(s.nativeId()).isNull();
        });
        assertThat(sessions).anySatisfy(s -> {
            assertThat(s.sessionId()).isEqualTo("codex-new1");
            assertThat(s.source()).isEqualTo("codex_desktop");
            assertThat(s.nativeId()).isEqualTo("th-99");
        });
    }
}
