package io.relaygate.control.repo;

import org.springframework.beans.factory.InitializingBean;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.ResultSet;
import java.util.HashSet;
import java.util.Locale;
import java.util.Set;

/**
 * Idempotent schema migrator ensuring pre-existing {@code rg_session} tables (created before
 * desktop session metadata columns were introduced) gain nullable {@code source} and
 * {@code native_id} columns without requiring manual DDL or dropping existing data.
 */
@Component
public class ControlSchemaMigrator implements InitializingBean {

    private final DataSource dataSource;
    private final JdbcTemplate jdbc;

    public ControlSchemaMigrator(DataSource dataSource, JdbcTemplate jdbc) {
        this.dataSource = dataSource;
        this.jdbc = jdbc;
    }

    @Override
    public void afterPropertiesSet() throws Exception {
        migrate();
    }

    public void migrate() throws Exception {
        Set<String> columns = loadExistingColumns("rg_session");
        if (columns.isEmpty()) {
            // Table does not exist yet; schema.sql will create it with all columns.
            return;
        }
        if (!columns.contains("source")) {
            jdbc.execute("ALTER TABLE rg_session ADD COLUMN source VARCHAR(32)");
        }
        if (!columns.contains("native_id")) {
            jdbc.execute("ALTER TABLE rg_session ADD COLUMN native_id VARCHAR(128)");
        }
    }

    private Set<String> loadExistingColumns(String tableName) throws Exception {
        Set<String> found = new HashSet<>();
        try (Connection conn = dataSource.getConnection()) {
            DatabaseMetaData meta = conn.getMetaData();
            String catalog = conn.getCatalog();
            String schema = conn.getSchema();
            collectColumns(meta, catalog, schema, tableName.toLowerCase(Locale.ROOT), found);
            if (found.isEmpty()) {
                collectColumns(meta, catalog, schema, tableName.toUpperCase(Locale.ROOT), found);
            }
        }
        return found;
    }

    private static void collectColumns(DatabaseMetaData meta,
                                       String catalog,
                                       String schema,
                                       String tablePattern,
                                       Set<String> target) throws Exception {
        try (ResultSet rs = meta.getColumns(catalog, schema, tablePattern, null)) {
            while (rs.next()) {
                String col = rs.getString("COLUMN_NAME");
                if (col != null) {
                    target.add(col.toLowerCase(Locale.ROOT));
                }
            }
        }
    }
}
