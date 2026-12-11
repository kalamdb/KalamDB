import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.List;
import java.util.UUID;

import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import org.hibernate.Session;
import org.hibernate.JDBCException;
import org.hibernate.boot.MetadataSources;
import org.hibernate.boot.registry.StandardServiceRegistryBuilder;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class HibernateExecuteAsTest {
    record Message(String userId, String id, String body) {}

    @Test
    void delegationIsolatesReadsAndGeneratedEntityWrites() throws Exception {
        String url = System.getenv("KALAMDB_HIBERNATE_URL");
        String admin = System.getenv().getOrDefault("KALAMDB_PGWIRE_USER", "root");
        String password = System.getenv().getOrDefault("KALAMDB_PGWIRE_PASSWORD", "");
        String suffix = UUID.randomUUID().toString().replace("-", "").substring(0, 12);
        String alice = "hibernate_a_" + suffix;
        String bob = "hibernate_b_" + suffix;
        String service = "hibernate_s_" + suffix;
        String schema = "hibernate_" + suffix;
        String userPassword = "HibernateProbe_" + suffix + "!aA1";
        try (var connection = DriverManager.getConnection(url, admin, password);
             var sql = connection.createStatement()) {
            sql.execute("CREATE SCHEMA " + schema);
            for (String user : List.of(alice, bob, service)) {
                String role = user.equals(service) ? "service" : "user";
                sql.execute("CREATE USER '" + user + "' WITH PASSWORD '" + userPassword + "' ROLE " + role);
            }
            sql.execute("CREATE TABLE " + schema + ".messages (id TEXT PRIMARY KEY, body TEXT NOT NULL) WITH (TYPE = 'USER')");
        }
        try {
        for (String user : List.of(alice, bob)) {
            try (var connection = DriverManager.getConnection(url, user, userPassword);
                 var insert = connection.prepareStatement("INSERT INTO " + schema + ".messages (id, body) VALUES (?, ?)")) {
                insert.setString(1, "same-id");
                insert.setString(2, user);
                assertEquals(1, insert.executeUpdate());
            }
        }
        var registry = new StandardServiceRegistryBuilder()
                .applySetting("hibernate.connection.url", url)
                .applySetting("hibernate.connection.username", service)
                .applySetting("hibernate.connection.password", userPassword)
                .applySetting("hibernate.connection.driver_class", "org.postgresql.Driver")
                .applySetting("hibernate.dialect", "org.hibernate.dialect.PostgreSQLDialect")
                .applySetting("hibernate.accessor.strategy", "reflection")
                .applySetting("hibernate.default_schema", schema)
                .applySetting("hibernate.connection.pool_size", 1)
                .build();
        try (var factory = new MetadataSources(registry).addAnnotatedClass(UserMessage.class)
                .buildMetadata().buildSessionFactory()) {
            try (var session = factory.openSession()) {
                for (String user : List.of(alice, bob, alice)) {
                    var transaction = session.beginTransaction();
                    var rows = session.createNativeQuery("EXECUTE AS '" + user
                            + "' (SELECT current_user, id, body FROM " + schema + ".messages WHERE id = ?)", Message.class)
                            .setParameter(1, "same-id").getResultList();
                    assertEquals(List.of(new Message(user, "same-id", user)), rows);
                    transaction.commit();
                }
                var transaction = session.beginTransaction();
                assertEquals(service, session.createNativeQuery("SELECT current_user", String.class).getSingleResult());
                transaction.commit();
            }
            try (var session = factory.openSession()) {
                var transaction = session.beginTransaction();
                selectUser(session, alice);
                var aliceMessage = session.find(UserMessage.class, "same-id");
                assertEquals(alice, aliceMessage.body);
                aliceMessage.body = "updated by Hibernate";
                session.persist(new UserMessage("generated-insert", "Alice only"));
                transaction.commit();
            }
            try (var session = factory.openSession()) {
                var transaction = session.beginTransaction();
                var denied = assertThrows(JDBCException.class,
                        () -> session.find(UserMessage.class, "generated-insert"));
                assertEquals("42501", denied.getSQLState());
                transaction.rollback();
            }
            try (var session = factory.openSession()) {
                var transaction = session.beginTransaction();
                selectUser(session, bob);
                assertEquals(bob, session.find(UserMessage.class, "same-id").body);
                assertNull(session.find(UserMessage.class, "generated-insert"));
                session.persist(new UserMessage("generated-insert", "Bob rolled back"));
                session.flush();
                transaction.rollback();
            }
            try (var session = factory.openSession()) {
                var transaction = session.beginTransaction();
                selectUser(session, bob);
                assertNull(session.find(UserMessage.class, "generated-insert"));
                transaction.commit();
            }
            try (var session = factory.openSession()) {
                var transaction = session.beginTransaction();
                selectUser(session, alice);
                assertEquals("updated by Hibernate", session.find(UserMessage.class, "same-id").body);
                var inserted = session.find(UserMessage.class, "generated-insert");
                assertEquals("Alice only", inserted.body);
                session.remove(inserted);
                transaction.commit();
            }
            try (var session = factory.openSession()) {
                var transaction = session.beginTransaction();
                selectUser(session, alice);
                assertNull(session.find(UserMessage.class, "generated-insert"));
                transaction.commit();
            }
        } finally {
            StandardServiceRegistryBuilder.destroy(registry);
        }
        try (var connection = DriverManager.getConnection(url, alice, userPassword);
             var query = connection.prepareStatement("EXECUTE AS '" + bob + "' (SELECT body FROM " + schema + ".messages WHERE id = ?)")) {
            query.setString(1, "same-id");
            assertEquals("42501", assertThrows(SQLException.class, query::executeQuery).getSQLState());
        }
        } finally {
            try (var connection = DriverManager.getConnection(url, admin, password);
                 var sql = connection.createStatement()) {
                for (String user : List.of(alice, bob, service)) {
                    sql.execute("DROP USER IF EXISTS '" + user + "'");
                }
                sql.execute("DROP SCHEMA IF EXISTS " + schema + " CASCADE");
            }
        }
    }

    private static void selectUser(Session session, String fixtureUser) {
        session.doWork(connection -> {
            try (var statement = connection.createStatement()) {
                statement.execute("SET LOCAL kalam.user_id = '" + fixtureUser + "'");
            }
        });
    }

    @Entity
    @Table(name = "messages")
    static class UserMessage {
        @Id
        String id;
        String body;

        protected UserMessage() {}

        UserMessage(String id, String body) {
            this.id = id;
            this.body = body;
        }
    }
}
