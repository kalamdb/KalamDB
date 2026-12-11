//! SQL function shapes that `test_context_functions.rs` does not cover:
//! ID generation, and context functions inside WHERE, CASE, COALESCE, CONCAT,
//! and subqueries.

use std::sync::Arc;

use datafusion::prelude::SessionContext;
use kalamdb_commons::{Role, UserId};
use kalamdb_core::sql::{context::ExecutionContext, datafusion_session::DataFusionSessionFactory};
use kalamdb_session::AuthSession;

fn create_test_session() -> Arc<SessionContext> {
    let factory =
        DataFusionSessionFactory::new().expect("Failed to create DataFusionSessionFactory");
    let session = factory.create_session();
    DataFusionSessionFactory::ensure_extended_functions(&session);
    Arc::new(session)
}

fn session_for(user_id: &str, role: Role) -> SessionContext {
    let auth_session = AuthSession::with_auth_details(
        UserId::new(user_id),
        role,
        kalamdb_commons::models::ConnectionInfo::new(None),
        kalamdb_session::AuthMethod::Bearer,
    );
    ExecutionContext::from_session(auth_session, create_test_session()).create_session_with_user()
}

async fn one_string(session: &SessionContext, sql: &str) -> String {
    let batches = session.sql(sql).await.expect(sql).collect().await.expect(sql);
    let column = batches[0].column(0);
    column
        .as_any()
        .downcast_ref::<datafusion::arrow::array::StringArray>()
        .unwrap()
        .value(0)
        .to_string()
}

#[tokio::test]
async fn id_functions_return_distinct_well_formed_values() {
    let session = session_for("u_alice", Role::User);
    let batches = session
        .sql("SELECT SNOWFLAKE_ID() AS snowflake, UUID_V7() AS uuid, ULID() AS ulid")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(batches[0].num_rows(), 1);
    let snowflake = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::Int64Array>()
        .unwrap()
        .value(0);
    let uuid = batches[0]
        .column(1)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::StringArray>()
        .unwrap()
        .value(0);
    let ulid = batches[0]
        .column(2)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::StringArray>()
        .unwrap()
        .value(0);
    assert!(snowflake > 0);
    assert_eq!(uuid.len(), 36);
    assert_eq!(uuid.matches('-').count(), 4);
    assert_eq!(ulid.len(), 26);
    assert!(!ulid.contains('-'));

    let many = session
        .sql(
            "SELECT SNOWFLAKE_ID() AS id UNION ALL SELECT SNOWFLAKE_ID() UNION ALL SELECT \
             SNOWFLAKE_ID()",
        )
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let ids: Vec<i64> = many
        .iter()
        .flat_map(|batch| {
            let column = batch
                .column(0)
                .as_any()
                .downcast_ref::<datafusion::arrow::array::Int64Array>()
                .unwrap();
            (0..batch.num_rows()).map(|row| column.value(row)).collect::<Vec<_>>()
        })
        .collect();
    assert_eq!(ids.len(), 3);
    assert!(ids.iter().all(|id| *id > 0));
    assert_eq!(ids.iter().collect::<std::collections::HashSet<_>>().len(), 3);

    let nested = session
        .sql("SELECT * FROM (SELECT SNOWFLAKE_ID() AS id, UUID_V7() AS uuid) AS sub")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(nested[0].num_rows(), 1);
    assert_eq!(
        one_string(
            &session,
            "SELECT CASE WHEN SNOWFLAKE_ID() > 0 THEN 'Valid ID' ELSE 'Invalid ID' END"
        )
        .await,
        "Valid ID"
    );
}

#[tokio::test]
async fn context_functions_work_inside_expressions() {
    let user = session_for("u_alice", Role::User);
    assert_eq!(
        user.sql("SELECT 1 WHERE KDB_CURRENT_USER() = 'u_alice'")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap()[0]
            .num_rows(),
        1
    );
    let mismatch = user
        .sql("SELECT 1 WHERE KDB_CURRENT_USER() = 'u_bob'")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert!(mismatch.is_empty() || mismatch[0].num_rows() == 0);
    assert_eq!(
        one_string(&user, "SELECT COALESCE(KDB_CURRENT_USER(), 'unknown')").await,
        "u_alice"
    );
    assert_eq!(
        one_string(
            &user,
            "SELECT CASE WHEN KDB_CURRENT_ROLE() = 'user' THEN 'Regular User' ELSE 'Unknown' END"
        )
        .await,
        "Regular User"
    );
    let present = user
        .sql("SELECT KDB_CURRENT_USER() IS NOT NULL")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert!(present[0]
        .column(0)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::BooleanArray>()
        .unwrap()
        .value(0));
    let nested = user
        .sql("SELECT * FROM (SELECT KDB_CURRENT_USER() AS name, KDB_CURRENT_ROLE() AS role) AS sub")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(nested[0].num_rows(), 1);

    let admin = session_for("u_bob", Role::Dba);
    assert_eq!(
        admin
            .sql("SELECT 1 WHERE KDB_CURRENT_USER() = 'u_bob' AND KDB_CURRENT_ROLE() = 'dba'")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap()[0]
            .num_rows(),
        1
    );
    assert_eq!(
        one_string(
            &admin,
            "SELECT CONCAT('User: ', KDB_CURRENT_USER(), ' Role: ', KDB_CURRENT_ROLE())"
        )
        .await,
        "User: u_bob Role: dba"
    );
}
