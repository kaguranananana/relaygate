package io.relaygate.control.repo;

import org.springframework.beans.factory.InitializingBean;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

import javax.sql.DataSource;
import java.sql.*;
import java.util.HashSet;
import java.util.Locale;
import java.util.Set;

/** Idempotent migrator adding nullable {@code source} and {@code native_id} columns to legacy {@code rg_session} tables. */
@Component
public class ControlSchemaMigrator implements InitializingBean {

    private final DataSource dataSource;
    private final JdbcTemplate jdbc;

    public ControlSchemaMigrator(DataSource dataSource, JdbcTemplate jdbc) {
        this.dataSource = dataSource;
        this.jdbc = jdbc;
    }

    @Override public void afterPropertiesSet() throws Exception { migrate(); }

    public void migrate() throws Exception {
        Set<String> cols = loadColumns("rg_session");
        if (cols.isEmpty()) return;
        if (!cols.contains("source")) jdbc.execute("ALTER TABLE rg_session ADD COLUMN source VARCHAR(32)");
        if (!cols.contains("native_id")) jdbc.execute("ALTER TABLE rg_session ADD COLUMN native_id VARCHAR(128)");
    }

    private Set<String> loadColumns(String table) throws Exception {
        Set<String> found = new HashSet<>();
        try (Connection conn = dataSource.getConnection()) {
            DatabaseMetaData meta = conn.getMetaData();
            for (String pattern : new String[]{table.toLowerCase(Locale.ROOT), table.toUpperCase(Locale.ROOT)}) {
                try (ResultSet rs = meta.getColumns(conn.getCatalog(), conn.getSchema(), pattern, null)) {
                    while (rs.next()) {
                        String col = rs.getString("COLUMN_NAME");
                        if (col != null) found.add(col.toLowerCase(Locale.ROOT));
                    }
                }
                if (!found.isEmpty()) break;
            }
        }
        return found;
    }
}
