import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.postgresql.PGStatement;

/**
 * PostgreSQL JDBC + HikariCP smoke against KalamDB pgwire.
 *
 * Args: jdbcUrl user password namespace table
 */
public final class JdbcPgwireSmoke {
    public static void main(String[] args) throws Exception {
        if (args.length != 5) {
            System.err.println("usage: JdbcPgwireSmoke jdbcUrl user password namespace table");
            System.exit(2);
        }
        String jdbcUrl = args[0];
        String user = args[1];
        String password = args[2];
        String namespace = args[3];
        String table = args[4];

        Class.forName("org.postgresql.Driver");
        driverManagerConnect(jdbcUrl, user, password);
        hikariPool(jdbcUrl, user, password, namespace, table);
        System.out.println("jdbc_pgwire_smoke_ok");
    }

    private static void driverManagerConnect(String jdbcUrl, String user, String password)
            throws Exception {
        Properties props = new Properties();
        props.setProperty("user", user);
        props.setProperty("password", password);
        props.setProperty("sslmode", "disable");
        props.setProperty("loginTimeout", "10");
        try (Connection conn = DriverManager.getConnection(jdbcUrl, props)) {
            assertIsolation(conn);
            System.out.println("driver_manager_ok");
        }
    }

    private static void hikariPool(
            String jdbcUrl, String user, String password, String namespace, String table)
            throws Exception {
        HikariConfig config = new HikariConfig();
        config.setJdbcUrl(jdbcUrl);
        config.setUsername(user);
        config.setPassword(password);
        config.setMaximumPoolSize(2);
        config.setMinimumIdle(0);
        config.setConnectionTimeout(15_000);
        config.setInitializationFailTimeout(15_000);
        config.addDataSourceProperty("sslmode", "disable");
        config.addDataSourceProperty("loginTimeout", "10");

        try (HikariDataSource ds = new HikariDataSource(config);
                Connection conn = ds.getConnection()) {
            System.out.println("hikari_pool_ok");
            assertIsolation(conn);
            if (!conn.getAutoCommit()) {
                throw new IllegalStateException("expected autocommit true");
            }
            System.out.println("autocommit_ok");

            try (Statement st = conn.createStatement();
                    ResultSet rs = st.executeQuery("SELECT 1")) {
                if (!rs.next() || rs.getInt(1) != 1) {
                    throw new IllegalStateException("SELECT 1 failed");
                }
            }
            System.out.println("select_1_ok");

            try (PreparedStatement ps = conn.prepareStatement("SELECT 1 AS n")) {
                try (ResultSet rs = ps.executeQuery()) {
                    if (!rs.next() || rs.getInt(1) != 1) {
                        throw new IllegalStateException("prepared SELECT 1 failed");
                    }
                }
            }
            System.out.println("prepared_select_ok");

            try (PreparedStatement ps = conn.prepareStatement("SELECT 1 AS n WHERE 1 = ?")) {
                ps.setInt(1, 1);
                try (ResultSet rs = ps.executeQuery()) {
                    if (!rs.next() || rs.getInt(1) != 1) {
                        throw new IllegalStateException("parameterized prepared query failed");
                    }
                }
            }
            System.out.println("prepared_param_ok");

            try (Statement st = conn.createStatement();
                    ResultSet rs = st.executeQuery("SHOW TRANSACTION ISOLATION LEVEL")) {
                if (!rs.next()) {
                    throw new IllegalStateException("SHOW TRANSACTION ISOLATION LEVEL returned no row");
                }
                String level = rs.getString(1);
                if (level == null || !level.equalsIgnoreCase("read committed")) {
                    throw new IllegalStateException("unexpected isolation SHOW value: " + level);
                }
            }
            System.out.println("show_isolation_ok");

            try (Statement st = conn.createStatement();
                    ResultSet rs = st.executeQuery("SHOW search_path")) {
                if (!rs.next() || rs.getString(1) == null) {
                    throw new IllegalStateException("SHOW search_path returned no value");
                }
            }
            System.out.println("show_search_path_ok");

            String qualified = namespace + "." + table;
            try (Statement st = conn.createStatement()) {
                st.execute("CREATE SCHEMA IF NOT EXISTS " + namespace);
                st.execute(
                        "CREATE TABLE IF NOT EXISTS "
                                + qualified
                                + " (id INT PRIMARY KEY, name TEXT)");
                st.execute("INSERT INTO " + qualified + " (id, name) VALUES (1, 'jdbc')");
                st.execute(
                        "CREATE OR REPLACE PROCEDURE "
                                + namespace
                                + ".ping()");
            }
            try (PreparedStatement ps =
                    conn.prepareStatement("SELECT name FROM " + qualified + " WHERE id = ?")) {
                ps.setInt(1, 1);
                try (ResultSet rs = ps.executeQuery()) {
                    if (!rs.next() || !"jdbc".equals(rs.getString(1))) {
                        throw new IllegalStateException("DML round-trip failed");
                    }
                }
            }
            System.out.println("dml_roundtrip_ok");
            hibernateStatementShapes(conn, qualified);
            System.out.println("hibernate_statement_shapes_ok");

            DatabaseMetaData meta = conn.getMetaData();
            String product = meta.getDatabaseProductName();
            if (product == null || product.isEmpty()) {
                throw new IllegalStateException("DatabaseMetaData.getDatabaseProductName was empty");
            }
            System.out.println("database_product=" + product);

            try (PreparedStatement ps =
                    conn.prepareStatement(
                            "SELECT table_name FROM information_schema.tables "
                                    + "WHERE table_schema = ? AND table_name = ?")) {
                ps.setString(1, namespace);
                ps.setString(2, table);
                try (ResultSet rs = ps.executeQuery()) {
                    if (!rs.next() || !table.equals(rs.getString(1))) {
                        throw new IllegalStateException(
                                "information_schema.tables did not find " + qualified);
                    }
                }
            }
            System.out.println("information_schema_tables_ok");

            int maxName = meta.getMaxColumnNameLength();
            if (maxName <= 0) {
                throw new IllegalStateException("getMaxColumnNameLength returned " + maxName);
            }
            System.out.println("max_column_name_length=" + maxName);

            boolean foundCatalog = false;
            try (ResultSet rs = meta.getCatalogs()) {
                while (rs.next()) {
                    if ("kalam".equals(rs.getString("TABLE_CAT"))) {
                        foundCatalog = true;
                    }
                }
            }
            if (!foundCatalog) {
                throw new IllegalStateException("getCatalogs did not include kalam");
            }
            System.out.println("get_catalogs_ok");

            boolean foundSchema = false;
            try (ResultSet rs = meta.getSchemas(null, namespace)) {
                while (rs.next()) {
                    if (namespace.equals(rs.getString("TABLE_SCHEM"))) {
                        foundSchema = true;
                    }
                }
            }
            if (!foundSchema) {
                throw new IllegalStateException("getSchemas did not include " + namespace);
            }
            System.out.println("get_schemas_ok");

            boolean foundType = false;
            try (ResultSet rs = meta.getTableTypes()) {
                while (rs.next()) {
                    if ("TABLE".equals(rs.getString("TABLE_TYPE"))) {
                        foundType = true;
                    }
                }
            }
            if (!foundType) {
                throw new IllegalStateException("getTableTypes did not include TABLE");
            }
            System.out.println("get_table_types_ok");

            boolean foundTable = false;
            try (ResultSet rs = meta.getTables(null, namespace, table, new String[] {"TABLE"})) {
                while (rs.next()) {
                    if (table.equals(rs.getString("TABLE_NAME"))
                            && namespace.equals(rs.getString("TABLE_SCHEM"))) {
                        foundTable = true;
                    }
                }
            }
            if (!foundTable) {
                throw new IllegalStateException("getTables did not find " + qualified);
            }
            System.out.println("get_tables_ok");

            boolean foundId = false;
            boolean foundName = false;
            try (ResultSet rs = meta.getColumns(null, namespace, table, null)) {
                while (rs.next()) {
                    String column = rs.getString("COLUMN_NAME");
                    if ("id".equals(column)) {
                        foundId = true;
                    } else if ("name".equals(column)) {
                        foundName = true;
                    }
                }
            }
            if (!foundId || !foundName) {
                throw new IllegalStateException(
                        "getColumns missing id/name for " + qualified);
            }
            System.out.println("get_columns_ok");

            boolean foundPk = false;
            try (ResultSet rs = meta.getPrimaryKeys(null, namespace, table)) {
                while (rs.next()) {
                    if ("id".equals(rs.getString("COLUMN_NAME"))) {
                        foundPk = true;
                    }
                }
            }
            if (!foundPk) {
                throw new IllegalStateException("getPrimaryKeys did not find id for " + qualified);
            }
            System.out.println("get_primary_keys_ok");

            boolean foundIndex = false;
            try (ResultSet rs = meta.getIndexInfo(null, namespace, table, false, true)) {
                while (rs.next()) {
                    if ("id".equals(rs.getString("COLUMN_NAME"))) {
                        foundIndex = true;
                    }
                }
            }
            if (!foundIndex) {
                throw new IllegalStateException("getIndexInfo did not find id for " + qualified);
            }
            System.out.println("get_index_info_ok");

            try (ResultSet rs = meta.getImportedKeys(null, namespace, table)) {
                while (rs.next()) {
                    // no FKs expected; the call must succeed for GUI browsers
                }
            }
            System.out.println("get_imported_keys_ok");

            try (ResultSet rs = meta.getExportedKeys(null, namespace, table)) {
                while (rs.next()) {
                    // no FKs expected; the call must succeed for GUI browsers
                }
            }
            System.out.println("get_exported_keys_ok");

            boolean foundProcedure = false;
            try (ResultSet rs = meta.getProcedures(null, namespace, "ping")) {
                while (rs.next()) {
                    if ("ping".equals(rs.getString("PROCEDURE_NAME"))) {
                        foundProcedure = true;
                    }
                }
            }
            if (!foundProcedure) {
                throw new IllegalStateException("getProcedures did not find ping in " + namespace);
            }
            System.out.println("get_procedures_ok");

            try (ResultSet rs = meta.getProcedureColumns(null, namespace, "ping", null)) {
                while (rs.next()) {
                    // argument rows are optional; the call must succeed
                }
            }
            System.out.println("get_procedure_columns_ok");

            try (ResultSet rs = meta.getFunctions(null, namespace, "%")) {
                while (rs.next()) {
                    // Kalam CALL-able procedures use prokind='p'
                }
            }
            System.out.println("get_functions_ok");

            try (ResultSet rs = meta.getBestRowIdentifier(
                    null, namespace, table, DatabaseMetaData.bestRowTemporary, true)) {
                boolean foundBestRowPk = false;
                while (rs.next()) {
                    if ("id".equals(rs.getString("COLUMN_NAME"))) {
                        foundBestRowPk = true;
                    }
                }
                if (!foundBestRowPk) {
                    throw new IllegalStateException(
                            "getBestRowIdentifier missed PK id for " + qualified);
                }
            }
            System.out.println("get_best_row_identifier_ok");

            try (ResultSet rs = meta.getTablePrivileges(null, namespace, table)) {
                while (rs.next()) {
                    // empty privileges are fine
                }
            }
            System.out.println("get_table_privileges_ok");

            try (ResultSet rs = meta.getColumnPrivileges(null, namespace, table, "%")) {
                while (rs.next()) {
                    // empty privileges are fine
                }
            }
            System.out.println("get_column_privileges_ok");

            try (ResultSet rs = meta.getUDTs(null, namespace, "%", null)) {
                while (rs.next()) {
                    // no DISTINCT/STRUCT types expected
                }
            }
            System.out.println("get_udts_ok");

            try (PreparedStatement ps = conn.prepareStatement(TABULARIS_COLUMNS_SQL)) {
                ps.setString(1, namespace);
                ps.setString(2, table);
                try (ResultSet rs = ps.executeQuery()) {
                    boolean foundTabularisId = false;
                    boolean foundTabularisPk = false;
                    while (rs.next()) {
                        if ("id".equals(rs.getString("column_name"))) {
                            foundTabularisId = true;
                            foundTabularisPk = rs.getBoolean("is_pk");
                        }
                    }
                    if (!foundTabularisId || !foundTabularisPk) {
                        throw new IllegalStateException(
                                "Tabularis column probe missed PK id for " + qualified);
                    }
                }
            }
            System.out.println("tabularis_columns_ok");

            try (PreparedStatement ps = conn.prepareStatement(TABULARIS_INDEXES_SQL)) {
                ps.setString(1, namespace);
                ps.setString(2, table);
                try (ResultSet rs = ps.executeQuery()) {
                    boolean found = false;
                    while (rs.next()) {
                        if ("id".equals(rs.getString("column_name"))) {
                            found = true;
                        }
                    }
                    if (!found) {
                        throw new IllegalStateException(
                                "Tabularis index probe missed id for " + qualified);
                    }
                }
            }
            System.out.println("tabularis_indexes_ok");

            try (PreparedStatement ps = conn.prepareStatement(TABULARIS_FKEYS_SQL)) {
                ps.setString(1, namespace);
                ps.setString(2, table);
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        // no FKs expected
                    }
                }
            }
            System.out.println("tabularis_fkeys_ok");

            try (PreparedStatement ps = conn.prepareStatement(TABULARIS_TRIGGERS_SQL)) {
                ps.setString(1, namespace);
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        // no triggers expected
                    }
                }
            }
            System.out.println("tabularis_triggers_ok");

            try (PreparedStatement ps = conn.prepareStatement(TABULARIS_ROUTINES_SQL)) {
                ps.setString(1, namespace);
                try (ResultSet rs = ps.executeQuery()) {
                    boolean found = false;
                    while (rs.next()) {
                        if ("ping".equals(rs.getString("proname"))) {
                            found = true;
                        }
                    }
                    if (!found) {
                        throw new IllegalStateException(
                                "Tabularis routines probe missed ping in " + namespace);
                    }
                }
            }
            System.out.println("tabularis_routines_ok");

            try (PreparedStatement ps =
                    conn.prepareStatement(
                            "SELECT routine_name, routine_type FROM information_schema.routines "
                                    + "WHERE routine_schema = ? AND routine_name = ?")) {
                ps.setString(1, namespace);
                ps.setString(2, "ping");
                try (ResultSet rs = ps.executeQuery()) {
                    if (!rs.next() || !"PROCEDURE".equals(rs.getString("routine_type"))) {
                        throw new IllegalStateException(
                                "information_schema.routines missed ping in " + namespace);
                    }
                }
            }
            System.out.println("information_schema_routines_ok");

            try (PreparedStatement ps =
                    conn.prepareStatement(
                            "SELECT p.parameter_name FROM information_schema.parameters p "
                                    + "JOIN information_schema.routines r "
                                    + "ON p.specific_name = r.specific_name "
                                    + "WHERE r.routine_schema = ? AND r.routine_name = ?")) {
                ps.setString(1, namespace);
                ps.setString(2, "ping");
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        // ping() has no arguments; the join must still succeed
                    }
                }
            }
            System.out.println("information_schema_parameters_ok");

            try (PreparedStatement ps = conn.prepareStatement(TABULARIS_ROUTINE_DEFINITION_SQL)) {
                ps.setString(1, namespace);
                ps.setString(2, "ping");
                try (ResultSet rs = ps.executeQuery()) {
                    if (!rs.next()) {
                        throw new IllegalStateException(
                                "Tabularis routine definition missed ping in " + namespace);
                    }
                    String definition = rs.getString("definition");
                    if (definition == null || !definition.toLowerCase().contains("ping")) {
                        throw new IllegalStateException(
                                "pg_get_functiondef did not return ping: " + definition);
                    }
                }
            }
            System.out.println("tabularis_routine_definition_ok");

            try (Statement st = conn.createStatement();
                    ResultSet rs = st.executeQuery("SELECT * FROM " + qualified)) {
                if (!rs.next()) {
                    throw new IllegalStateException("SELECT * returned no rows for " + qualified);
                }
                if (!"jdbc".equals(rs.getString("name"))) {
                    throw new IllegalStateException("SELECT * did not return inserted row");
                }
            }
            System.out.println("select_star_ok");

            String keywords = meta.getSQLKeywords();
            if (keywords == null) {
                throw new IllegalStateException("getSQLKeywords returned null");
            }
            System.out.println("get_sql_keywords_ok");

            String uuidTable = table + "_uuid";
            String uuidQualified = namespace + "." + uuidTable;
            try (Statement st = conn.createStatement()) {
                st.execute(
                        "CREATE TABLE IF NOT EXISTS "
                                + uuidQualified
                                + " (id UUID PRIMARY KEY, name TEXT, amount DECIMAL(18,4))");
            }
            boolean foundUuidId = false;
            boolean foundUuidName = false;
            try (ResultSet rs = meta.getColumns(null, namespace, uuidTable, null)) {
                while (rs.next()) {
                    String column = rs.getString("COLUMN_NAME");
                    if ("id".equals(column)) {
                        foundUuidId = true;
                    } else if ("name".equals(column)) {
                        foundUuidName = true;
                    }
                }
            }
            if (!foundUuidId || !foundUuidName) {
                throw new IllegalStateException(
                        "getColumns missing id/name for " + uuidQualified);
            }
            System.out.println("get_uuid_columns_ok");
            validateHibernateMetadataAndUuid(conn, uuidQualified);
            System.out.println("hibernate_metadata_and_uuid_ok");
            try (Connection admin = ds.getConnection()) {
                delegatedUserWrites(jdbcUrl, admin, namespace, table);
            }
            System.out.println("delegated_user_writes_ok");
        }
    }

    private static void hibernateStatementShapes(Connection conn, String table)
            throws Exception {
        conn.setAutoCommit(false);
        try (PreparedStatement insert = conn.prepareStatement(
                    "INSERT INTO " + table + " (id, name) VALUES (?, ?)");
                PreparedStatement update = conn.prepareStatement(
                    "UPDATE " + table + " SET name = ? WHERE id = ?");
                PreparedStatement delete = conn.prepareStatement(
                    "DELETE FROM " + table + " WHERE id = ?");
                PreparedStatement page = conn.prepareStatement(
                    "SELECT id FROM " + table + " ORDER BY id OFFSET ? ROWS FETCH NEXT ? ROWS ONLY")) {
            for (int id : new int[] {2, 3}) {
                insert.setInt(1, id);
                insert.setString(2, "hibernate");
                insert.addBatch();
            }
            int[] counts = insert.executeBatch();
            if (counts.length != 2 || counts[0] != 1 || counts[1] != 1) {
                throw new IllegalStateException("unexpected INSERT batch counts: "
                        + Arrays.toString(counts));
            }

            page.setInt(1, 1);
            page.setInt(2, 1);
            try (ResultSet rs = page.executeQuery()) {
                if (!rs.next() || rs.getInt(1) != 2 || rs.next()) {
                    throw new IllegalStateException("OFFSET/FETCH did not return exactly id 2");
                }
            }

            update.setString(1, "edited");
            update.setInt(2, 2);
            requireRowCount("UPDATE", 1, update.executeUpdate());
            update.setInt(2, 999);
            requireRowCount("UPDATE missing row", 0, update.executeUpdate());

            var savepoint = conn.setSavepoint("before_update");
            update.setString(1, "updated");
            update.setInt(2, 1);
            requireRowCount("UPDATE before savepoint rollback", 1, update.executeUpdate());
            conn.rollback(savepoint);
            conn.releaseSavepoint(savepoint);
            try (Statement sql = conn.createStatement();
                    ResultSet rows = sql.executeQuery("SELECT name FROM " + table + " WHERE id = 1")) {
                if (!rows.next() || !"jdbc".equals(rows.getString(1))) {
                    throw new IllegalStateException("savepoint did not roll back UPDATE");
                }
            }
            requireRowCount("UPDATE after savepoint rollback", 1, update.executeUpdate());
            try (PreparedStatement byNewName = conn.prepareStatement(
                    "DELETE FROM " + table + " WHERE name = ?")) {
                byNewName.setString(1, "updated");
                requireRowCount("DELETE using a staged column", 1, byNewName.executeUpdate());
            }
            delete.setInt(1, 3);
            requireRowCount("DELETE", 1, delete.executeUpdate());
            requireRowCount("repeated DELETE", 0, delete.executeUpdate());
            requireRowCount("DELETE missing row", 0, delete.executeUpdate());
            conn.rollback();
        } finally {
            conn.rollback();
            conn.setAutoCommit(true);
        }

        try (Statement st = conn.createStatement();
                ResultSet rs = st.executeQuery("SELECT id, name FROM " + table + " ORDER BY id")) {
            if (!rs.next() || rs.getInt(1) != 1 || !"jdbc".equals(rs.getString(2)) || rs.next()) {
                throw new IllegalStateException("rollback did not restore the original rows");
            }
        }
    }

    private static void requireRowCount(String operation, int expected, int actual) {
        if (actual != expected) {
            throw new IllegalStateException(operation + " affected " + actual
                    + " rows, expected " + expected);
        }
    }

    private static void validateHibernateMetadataAndUuid(Connection conn, String table)
            throws Exception {
        UUID id = UUID.randomUUID();
        BigDecimal amount = new BigDecimal("-123.4567");
        try (PreparedStatement insert = conn.prepareStatement(
                    "INSERT INTO " + table + " (id, name, amount) VALUES (?, ?, ?)");
                PreparedStatement find = conn.prepareStatement(
                    "SELECT id, amount FROM " + table + " WHERE id = ?");
                PreparedStatement delete = conn.prepareStatement(
                    "DELETE FROM " + table + " AS e WHERE e.id = ?")) {
            insert.unwrap(PGStatement.class).setPrepareThreshold(1);
            insert.setObject(1, id);
            insert.setString(2, "binary UUID");
            insert.setBigDecimal(3, amount);
            if (insert.getMetaData() != null) {
                throw new IllegalStateException("plain INSERT was described as returning rows");
            }
            insert.addBatch();
            int[] counts = insert.executeBatch();
            if (counts.length != 1 || counts[0] != 1) {
                throw new IllegalStateException("unexpected prepared UUID INSERT counts: "
                        + java.util.Arrays.toString(counts));
            }

            // Use a named preparation immediately so pgJDBC can read binary UUID results.
            find.unwrap(PGStatement.class).setPrepareThreshold(1);
            find.setObject(1, id);
            for (int i = 0; i < 2; i++) {
                try (ResultSet rows = find.executeQuery()) {
                    if (!rows.next() || !id.equals(rows.getObject(1, UUID.class))
                            || !amount.equals(rows.getBigDecimal(2)) || rows.next()) {
                        throw new IllegalStateException("UUID and NUMERIC did not round trip");
                    }
                }
            }

            delete.setObject(1, id);
            requireRowCount("aliased UUID DELETE", 1, delete.executeUpdate());
        }
        try (Statement sql = conn.createStatement();
                ResultSet sequences = sql.executeQuery(
                    "SELECT sequence_name FROM information_schema.sequences")) {
            if (sequences.next()) {
                throw new IllegalStateException("no standalone sequences have been created");
            }
        }
        try (Statement sql = conn.createStatement()) {
            try {
                sql.executeQuery("SELECT id FROM " + table + " FOR UPDATE");
                throw new IllegalStateException("FOR UPDATE returned without acquiring a lock");
            } catch (SQLException error) {
                if (!"0A000".equals(error.getSQLState())) {
                    throw error;
                }
            }
        }
    }

    private static void delegatedUserWrites(
            String jdbcUrl, Connection admin, String namespace, String suffix) throws Exception {
        String alice = suffix + "_alice";
        String bob = suffix + "_bob";
        String writer = suffix + "_writer";
        String promoted = suffix + "_promoted";
        String password = "JdbcProbe_" + UUID.randomUUID().toString().replace("-", "") + "!aA1";
        String table = namespace + "." + suffix + "_private";
        String shared = namespace + "." + suffix + "_shared";
        try (Statement sql = admin.createStatement()) {
            sql.execute("CREATE USER '" + alice + "' WITH PASSWORD '" + password + "' ROLE user");
            sql.execute("CREATE USER '" + bob + "' WITH PASSWORD '" + password + "' ROLE user");
            sql.execute("CREATE USER '" + writer + "' WITH PASSWORD '" + password + "' ROLE service");
            sql.execute("CREATE USER '" + promoted + "' WITH PASSWORD '" + password + "' ROLE user");
            sql.execute("CREATE TABLE " + table
                    + " (id TEXT PRIMARY KEY, body TEXT NOT NULL) WITH (TYPE = 'USER')");
            sql.execute("CREATE TABLE " + shared + " (id TEXT PRIMARY KEY, body TEXT NOT NULL)");
        }
        HikariConfig config = new HikariConfig();
        config.setJdbcUrl(jdbcUrl);
        config.setUsername(writer);
        config.setPassword(password);
        config.setMaximumPoolSize(2);
        config.setConnectionTimeout(5_000);
        config.addDataSourceProperty("prepareThreshold", "1");
        try {
        try (HikariDataSource pool = new HikariDataSource(config);
                Connection aliceConn = DriverManager.getConnection(jdbcUrl, alice, password);
                Connection bobConn = DriverManager.getConnection(jdbcUrl, bob, password)) {
            try (Connection conn = pool.getConnection()) {
                assertCurrentUser(conn, writer);
                requireRowCount("delegated Alice INSERT", 1,
                        insertAs(conn, table, alice, "shared-key", "alice"));
                requireRowCount("delegated Bob INSERT", 1,
                        insertAs(conn, table, bob, "shared-key", "bob"));
                try (PreparedStatement update = conn.prepareStatement("EXECUTE AS '" + alice
                            + "' (UPDATE " + table + " SET body = ? WHERE id = ?)");
                        PreparedStatement delete = conn.prepareStatement("EXECUTE AS '" + bob
                            + "' (DELETE FROM " + table + " WHERE id = ?)")) {
                    update.setString(1, "alice updated");
                    update.setString(2, "shared-key");
                    requireRowCount("delegated UPDATE", 1, update.executeUpdate());
                    delete.setString(1, "shared-key");
                    requireRowCount("delegated DELETE", 1, delete.executeUpdate());
                }
                assertCurrentUser(conn, writer);
                requireSqlState("42501", () -> assertPrivateRow(conn, table, "shared-key", null));
                conn.setAutoCommit(false);
                requireRowCount("transactional delegated INSERT", 1,
                        insertAs(conn, table, alice, "rolled-back", "rollback"));
                conn.rollback();
                conn.setAutoCommit(true);
                assertCurrentUser(conn, writer);
            }
            try (Connection writerConn = DriverManager.getConnection(jdbcUrl, writer, password)) {
                requireSqlState("42501", () ->
                        insertAs(writerConn, table, "root", "blocked", "blocked"));
                requireSqlState("0A000", () ->
                        insertAs(writerConn, shared, alice, "blocked", "blocked"));
            }
            try (Connection conn = pool.getConnection();
                    PreparedStatement prepared = conn.prepareStatement("EXECUTE AS '" + promoted
                            + "' (INSERT INTO " + table + " (id, body) VALUES (?, ?))");
                    Statement roles = admin.createStatement()) {
                prepared.setString(1, "before-promotion");
                prepared.setString(2, "ordinary user");
                requireRowCount("delegated INSERT before role change", 1, prepared.executeUpdate());
                roles.execute("ALTER USER '" + promoted + "' SET ROLE dba");
                prepared.setString(1, "after-promotion");
                requireSqlState("42501", prepared::executeUpdate);
                assertCurrentUser(conn, writer);
            }

            try (Connection conn = pool.getConnection()) {
                transactionLocalUser(conn, table, alice, bob, writer);
            }
            verifyPartitionAccessGuard(jdbcUrl, admin, table, alice, writer, password);
            try (Statement statement = aliceConn.createStatement()) {
                aliceConn.setAutoCommit(false);
                requireSqlState("42501", () -> statement.execute("SET LOCAL kalam.user_id = '" + bob + "'"));
                requireSqlState("25P02", () -> assertCurrentUser(aliceConn, alice));
                aliceConn.rollback();
                aliceConn.setAutoCommit(true);
            }
            System.out.println("transaction_local_user_ok");

            var simpleProperties = new Properties();
            simpleProperties.setProperty("user", writer);
            simpleProperties.setProperty("password", password);
            simpleProperties.setProperty("preferQueryMode", "simple");
            try (Connection simpleConn = DriverManager.getConnection(jdbcUrl, simpleProperties)) {
                requireRowCount("simple-protocol delegated INSERT", 1,
                        insertAs(simpleConn, table, bob, "simple-key", "bob"));
                assertCurrentUser(simpleConn, writer);
            }
            assertPrivateRow(aliceConn, table, "simple-key", null);
            assertPrivateRow(bobConn, table, "simple-key", "bob");
            assertPrivateRow(aliceConn, table, "shared-key", "alice updated");
            assertPrivateRow(bobConn, table, "shared-key", null);
            assertPrivateRow(aliceConn, table, "rolled-back", null);
            aliceConn.setAutoCommit(false);
            requireSqlState("42501", () -> insertAs(aliceConn, table, bob, "blocked", "blocked"));
            requireSqlState("25P02", () -> assertCurrentUser(aliceConn, alice));
            aliceConn.rollback();
            aliceConn.setAutoCommit(true);
            assertCurrentUser(aliceConn, alice);
            assertCurrentUser(bobConn, bob);
            assertCurrentUser(aliceConn, alice);
            assertPrivateRow(bobConn, table, "blocked", null);

            var start = new CountDownLatch(1);
            var workers = Executors.newFixedThreadPool(6);
            try {
                var results = new ArrayList<Future<?>>();
                for (int pair = 0; pair < 3; pair++) {
                    for (String target : new String[] {alice, bob}) {
                        String id = "parallel-" + pair;
                        results.add(workers.submit(() -> {
                            start.await();
                            try (Connection conn = pool.getConnection()) {
                                conn.setAutoCommit(false);
                                for (int index = 0; index < 4; index++) {
                                    requireRowCount("parallel delegated INSERT", 1,
                                            insertAs(conn, table, target, id + "-" + index, target));
                                }
                                assertCurrentUser(conn, writer);
                                conn.commit();
                            }
                            return null;
                        }));
                    }
                }
                start.countDown();
                for (Future<?> result : results) {
                    result.get(20, TimeUnit.SECONDS);
                }
            } finally {
                workers.shutdownNow();
            }
            requireOneConcurrentCommit(pool, table, alice);
            assertPrivateRow(aliceConn, table, "contested", "concurrent");
            assertPrivateRow(bobConn, table, "contested", null);
            assertPrivateRow(aliceConn, table, "after-conflict", "recovered");
            assertPrivateRow(bobConn, table, "after-conflict", null);
            for (int pair = 0; pair < 3; pair++) {
                for (int index = 0; index < 4; index++) {
                    String key = "parallel-" + pair + "-" + index;
                    assertPrivateRow(aliceConn, table, key, alice);
                    assertPrivateRow(bobConn, table, key, bob);
                }
            }
        }
        } finally {
            try (Statement sql = admin.createStatement()) {
                for (String user : new String[] {alice, bob, writer, promoted}) {
                    sql.execute("DROP USER IF EXISTS '" + user + "'");
                }
            }
        }
    }

    private static void requireOneConcurrentCommit(HikariDataSource pool, String table, String user)
            throws Exception {
        var connected = new CountDownLatch(2);
        ExecutorService workers = Executors.newFixedThreadPool(2);
        try {
            var results = new ArrayList<Future<Boolean>>();
            for (int worker = 0; worker < 2; worker++) {
                results.add(workers.submit(() -> {
                    try (Connection conn = pool.getConnection()) {
                        conn.setAutoCommit(false);
                        assertCurrentUser(conn, conn.getMetaData().getUserName());
                        connected.countDown();
                        if (!connected.await(10, TimeUnit.SECONDS)) {
                            throw new IllegalStateException("both competing transactions need a connection");
                        }
                        try {
                            requireRowCount("contested INSERT", 1,
                                    insertAs(conn, table, user, "contested", "concurrent"));
                            conn.commit();
                            return true;
                        } catch (SQLException error) {
                            try {
                                conn.rollback();
                            } catch (SQLException rollbackError) {
                                error.addSuppressed(rollbackError);
                                throw error;
                            }
                            if (!"23505".equals(error.getSQLState()) && !"40001".equals(error.getSQLState())) {
                                throw error;
                            }
                            conn.setAutoCommit(true);
                            assertCurrentUser(conn, conn.getMetaData().getUserName());
                            requireRowCount("delegated INSERT after conflict", 1,
                                    insertAs(conn, table, user, "after-conflict", "recovered"));
                            return false;
                        }
                    }
                }));
            }
            if (results.get(0).get(20, TimeUnit.SECONDS)
                    .equals(results.get(1).get(20, TimeUnit.SECONDS))) {
                throw new IllegalStateException("exactly one duplicate USER insert must commit");
            }
        } finally {
            workers.shutdownNow();
        }
    }

    private static void verifyPartitionAccessGuard(
            String jdbcUrl, Connection admin, String table, String alice, String writer, String password)
            throws SQLException {
        String stream = table + "_stream";
        String view = table + "_view";
        try (Statement sql = admin.createStatement()) {
            sql.execute("CREATE TABLE " + stream
                    + " (id TEXT PRIMARY KEY, body TEXT NOT NULL) WITH (TYPE = 'STREAM', TTL_SECONDS = 3600)");
            sql.execute("CREATE VIEW " + view + " AS SELECT id FROM " + table);
            String sharedCopy = table + "_copy";
            sql.execute("CREATE TABLE " + sharedCopy + " (id TEXT PRIMARY KEY, body TEXT NOT NULL)");
            requireSqlState("42501", () -> sql.executeQuery("SELECT * FROM " + table + " LIMIT 0"));
            requireSqlState("42501", () -> sql.executeUpdate(
                    "INSERT INTO " + sharedCopy + " SELECT id, body FROM " + table));
            requireSqlState("42501", () -> sql.executeQuery(
                    "SELECT * FROM vector_search('" + table + "', 'body', '[1]') LIMIT 0"));
        }
        var props = new Properties();
        props.setProperty("user", writer);
        props.setProperty("password", password);
        props.setProperty("preferQueryMode", "simple");
        try (Connection conn = DriverManager.getConnection(jdbcUrl, props);
             Statement sql = conn.createStatement()) {
            requireSqlState("42501", () -> sql.executeQuery("SELECT EXISTS (SELECT 1 FROM " + table + ")"));
            requireSqlState("42501", () -> sql.executeQuery("SELECT * FROM " + view + " WHERE false"));
            requireSqlState("42501", () -> sql.executeQuery("SELECT * FROM " + stream));
            requireSqlState("42501", () -> sql.executeUpdate("INSERT INTO " + stream + " VALUES ('blocked', 'no user')"));
            requireSqlState("42501", () -> sql.executeUpdate("UPDATE " + table + " SET body = 'blocked' WHERE false"));
            requireSqlState("42501", () -> sql.executeUpdate("DELETE FROM " + table + " WHERE false"));
            requireSqlState("42501", () -> sql.execute(
                    "INSERT INTO " + table + " VALUES ('no-batch-1', 'blocked'); "
                    + "INSERT INTO " + table + " VALUES ('no-batch-2', 'blocked')"));

            requireRowCount("delegated STREAM insert", 1, insertAs(conn, stream, alice, "event", "Alice"));
            try (Connection ordinary = DriverManager.getConnection(jdbcUrl, alice, password)) {
                assertPrivateRow(ordinary, stream, "event", "Alice");
            }
            conn.setAutoCommit(false);
            sql.execute("SET LOCAL kalam.user_id = '" + alice + "'");
            assertPrivateRow(conn, table, "transaction-local", "alice");
            try (ResultSet rows = sql.executeQuery("SELECT id FROM " + view + " WHERE id = 'transaction-local'")) {
                if (!rows.next() || !"transaction-local".equals(rows.getString(1)) || rows.next()) {
                    throw new IllegalStateException("selected user cannot read its row through the view");
                }
            }
            sql.execute("SET LOCAL kalam.user_id TO DEFAULT");
            requireSqlState("42501", () -> sql.executeQuery("SELECT * FROM " + table));
            conn.rollback();
        }
    }

    private static void transactionLocalUser(
            Connection conn, String table, String alice, String bob, String writer) throws SQLException {
        try (Statement settings = conn.createStatement();
                PreparedStatement read = conn.prepareStatement("SELECT body FROM " + table + " WHERE id = ?");
                PreparedStatement insert = conn.prepareStatement("INSERT INTO " + table + " (id, body) VALUES (?, ?)")) {
            requireSqlState("25000", () -> settings.execute("SET LOCAL kalam.user_id = '" + alice + "'"));
            conn.setAutoCommit(false);
            settings.execute("SET LOCAL kalam.user_id = '" + alice + "'");
            assertCurrentUser(conn, alice);
            insert.setString(1, "transaction-local");
            insert.setString(2, "alice");
            requireRowCount("local Alice INSERT", 1, insert.executeUpdate());

            var savepoint = conn.setSavepoint();
            settings.execute("SET LOCAL kalam.user_id = '" + bob + "'");
            assertCurrentUser(conn, bob);
            read.setString(1, "transaction-local");
            var crossGroup = false;
            try (ResultSet rows = read.executeQuery()) {
                if (rows.next()) {
                    throw new IllegalStateException("Bob saw Alice's uncommitted row");
                }
            } catch (SQLException error) {
                if (!"XX000".equals(error.getSQLState())
                        || error.getMessage() == null
                        || !error.getMessage().contains("already bound to data raft group")) {
                    throw error;
                }
                crossGroup = true;
            }
            if (!crossGroup) {
                insert.setString(2, "bob");
                requireRowCount("local Bob INSERT", 1, insert.executeUpdate());
            }
            conn.rollback(savepoint);
            assertCurrentUser(conn, alice);
            try (ResultSet rows = read.executeQuery()) {
                if (!rows.next() || !"alice".equals(rows.getString(1)) || rows.next()) {
                    throw new IllegalStateException("prepared read did not return Alice's row after rollback to savepoint");
                }
            }
            conn.commit();
            conn.setAutoCommit(true);
            assertCurrentUser(conn, writer);
            requireSqlState("42501", read::executeQuery);
            requireSqlState("42501", insert::executeUpdate);
            conn.setAutoCommit(false);
            requireSqlState("42501", read::executeQuery);
            conn.rollback();
            conn.setAutoCommit(true);

            conn.setAutoCommit(false);
            settings.execute("SET LOCAL kalam.user_id = '" + bob + "'");
            assertPrivateRow(conn, table, "transaction-local", null);
            conn.rollback();
            conn.setAutoCommit(true);
            assertCurrentUser(conn, writer);
            requireSqlState("42501", read::executeQuery);

            conn.setAutoCommit(false);
            settings.execute("SET LOCAL kalam.user_id = '" + alice + "'");
            insert.setString(1, "failed-commit");
            insert.setString(2, "alice");
            requireRowCount("INSERT before denied user switch", 1, insert.executeUpdate());
            requireSqlState("42501", () -> settings.execute("SET LOCAL kalam.user_id = 'root'"));
            conn.commit();
            conn.setAutoCommit(true);
            assertCurrentUser(conn, writer);

            conn.setAutoCommit(false);
            settings.execute("SET LOCAL kalam.user_id = '" + alice + "'");
            assertPrivateRow(conn, table, "failed-commit", null);
            conn.rollback();
            conn.setAutoCommit(true);
            conn.setAutoCommit(false);
            settings.execute("SET LOCAL kalam.user_id = '" + alice + "'");
            insert.setString(1, "transaction-local-cursor");
            insert.setString(2, "alice");
            requireRowCount("cursor fixture INSERT", 1, insert.executeUpdate());
            try (PreparedStatement cursor = conn.prepareStatement("SELECT body FROM " + table + " ORDER BY id")) {
                cursor.setFetchSize(1);
                try (ResultSet rows = cursor.executeQuery()) {
                    if (!rows.next()) {
                        throw new IllegalStateException("expected initial cursor row");
                    }
                    settings.execute("SET LOCAL kalam.user_id = '" + bob + "'");
                    requireSqlState("34000", rows::next);
                }
            }
            conn.rollback();
            conn.setAutoCommit(true);
            requireSqlState("0A000", () -> settings.execute("SET kalam.user_id = '" + alice + "'"));
        }
    }

    private static int insertAs(
            Connection conn, String table, String user, String id, String body) throws SQLException {
        try (PreparedStatement sql = conn.prepareStatement(
                "EXECUTE AS '" + user + "' (INSERT INTO " + table + " (id, body) VALUES (?, ?))")) {
            sql.setString(1, id);
            sql.setString(2, body);
            return sql.executeUpdate();
        }
    }

    private static void assertPrivateRow(Connection conn, String table, String id, String body)
            throws SQLException {
        try (PreparedStatement sql = conn.prepareStatement(
                "SELECT body FROM " + table + " WHERE id = ?")) {
            sql.setString(1, id);
            try (ResultSet rows = sql.executeQuery()) {
                if (body == null ? rows.next() : !rows.next() || !body.equals(rows.getString(1)) || rows.next()) {
                    throw new IllegalStateException("unexpected USER row for " + conn.getMetaData().getUserName());
                }
            }
        }
    }

    private static void assertCurrentUser(Connection conn, String expected) throws SQLException {
        try (Statement sql = conn.createStatement();
                ResultSet rows = sql.executeQuery("SELECT current_user")) {
            if (!rows.next() || !expected.equals(rows.getString(1))) {
                throw new IllegalStateException("expected connection identity " + expected);
            }
        }
    }

    private static void requireSqlState(String expected, SqlOperation operation) throws SQLException {
        try {
            operation.run();
        } catch (SQLException error) {
            if (expected.equals(error.getSQLState())) {
                return;
            }
            throw error;
        }
        throw new IllegalStateException("expected SQLSTATE " + expected);
    }

    @FunctionalInterface
    private interface SqlOperation {
        void run() throws SQLException;
    }

    private static void assertIsolation(Connection conn) throws Exception {
        int isolation = conn.getTransactionIsolation();
        if (isolation != Connection.TRANSACTION_READ_COMMITTED) {
            throw new IllegalStateException("unexpected isolation constant: " + isolation);
        }
        System.out.println("isolation=" + isolation);
    }

    private static final String TABULARIS_COLUMNS_SQL =
            "SELECT c.column_name::text, CASE WHEN c.data_type = 'USER-DEFINED' THEN "
                    + "c.udt_name::text ELSE c.data_type::text END AS data_type, "
                    + "c.is_nullable::text, c.column_default::text, c.is_identity::text, "
                    + "c.character_maximum_length, "
                    + "(SELECT string_agg('''' || replace(e.enumlabel, '''', '''''') || '''', ',' "
                    + "ORDER BY e.enumsortorder) FROM pg_enum e JOIN pg_type t ON t.oid = e.enumtypid "
                    + "JOIN pg_namespace tn ON tn.oid = t.typnamespace WHERE t.typname = c.udt_name "
                    + "AND tn.nspname = c.udt_schema) AS enum_values, EXISTS ( SELECT 1 FROM "
                    + "pg_constraint pk_con JOIN pg_class pk_table ON pk_table.oid = pk_con.conrelid "
                    + "JOIN pg_namespace pk_schema ON pk_schema.oid = pk_table.relnamespace JOIN "
                    + "unnest(pk_con.conkey) AS pk_col(attnum) ON true JOIN pg_attribute pk_att ON "
                    + "pk_att.attrelid = pk_table.oid AND pk_att.attnum = pk_col.attnum AND NOT "
                    + "pk_att.attisdropped WHERE pk_con.contype = 'p' AND pk_schema.nspname = "
                    + "c.table_schema AND pk_table.relname = c.table_name AND pk_att.attname = "
                    + "c.column_name ) AS is_pk FROM information_schema.columns c WHERE "
                    + "c.table_schema = ? AND c.table_name = ? ORDER BY c.ordinal_position";

    private static final String TABULARIS_INDEXES_SQL =
            "SELECT i.relname AS index_name, COALESCE(a.attname::text, "
                    + "pg_get_indexdef(ix.indexrelid, k.n::int, true)) AS column_name, "
                    + "ix.indisunique AS is_unique, ix.indisprimary AS is_primary, k.n::int AS "
                    + "seq_in_index, (k.attnum = 0) AS is_expression FROM pg_class t JOIN "
                    + "pg_namespace n ON t.relnamespace = n.oid JOIN pg_index ix ON t.oid = "
                    + "ix.indrelid JOIN pg_class i ON i.oid = ix.indexrelid CROSS JOIN LATERAL "
                    + "unnest(string_to_array(ix.indkey::text, ' ')::int2[]) WITH ORDINALITY AS "
                    + "k(attnum, n) LEFT JOIN pg_attribute a ON a.attrelid = t.oid AND a.attnum = "
                    + "k.attnum AND k.attnum <> 0 WHERE t.relkind IN ('r', 'm') AND n.nspname = ? "
                    + "AND t.relname = ? ORDER BY i.relname, k.n";

    private static final String TABULARIS_FKEYS_SQL =
            "SELECT con.conname::text AS constraint_name, src_att.attname::text AS column_name, "
                    + "ref_nsp.nspname::text AS foreign_schema_name, ref_cl.relname::text AS "
                    + "foreign_table_name, ref_att.attname::text AS foreign_column_name FROM "
                    + "pg_constraint con JOIN pg_class src_cl ON src_cl.oid = con.conrelid JOIN "
                    + "pg_namespace src_nsp ON src_nsp.oid = src_cl.relnamespace JOIN pg_class "
                    + "ref_cl ON ref_cl.oid = con.confrelid JOIN pg_namespace ref_nsp ON "
                    + "ref_nsp.oid = ref_cl.relnamespace JOIN unnest(con.conkey, con.confkey) AS "
                    + "cols(src_attnum, ref_attnum) ON true JOIN pg_attribute src_att ON "
                    + "src_att.attrelid = src_cl.oid AND src_att.attnum = cols.src_attnum AND NOT "
                    + "src_att.attisdropped JOIN pg_attribute ref_att ON ref_att.attrelid = "
                    + "ref_cl.oid AND ref_att.attnum = cols.ref_attnum AND NOT "
                    + "ref_att.attisdropped WHERE con.contype = 'f' AND con.conparentid = 0 AND "
                    + "src_nsp.nspname = ? AND src_cl.relname = ? ORDER BY con.conname, "
                    + "cols.src_attnum";

    private static final String TABULARIS_TRIGGERS_SQL =
            "SELECT t.trigger_name AS name, t.event_object_table AS table_name, "
                    + "string_agg(t.event_manipulation, ' OR ' ORDER BY t.event_manipulation) AS "
                    + "event, t.action_timing AS timing FROM information_schema.triggers t WHERE "
                    + "t.trigger_schema = ? GROUP BY t.trigger_name, t.event_object_table, "
                    + "t.action_timing ORDER BY t.trigger_name";

    private static final String TABULARIS_ROUTINES_SQL =
            "SELECT proname, prokind FROM pg_proc WHERE pronamespace = (SELECT oid FROM "
                    + "pg_namespace WHERE nspname = ?) AND prokind IN ('f', 'p') ORDER BY proname";

    private static final String TABULARIS_ROUTINE_DEFINITION_SQL =
            "SELECT pg_get_functiondef(p.oid) as definition FROM pg_proc p JOIN pg_namespace n "
                    + "ON p.pronamespace = n.oid WHERE n.nspname = ? AND p.proname = ? LIMIT 1";

    private JdbcPgwireSmoke() {}
}
