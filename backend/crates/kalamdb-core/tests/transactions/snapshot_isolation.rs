use std::sync::Arc;

use crate::support::{
    create_cluster_app_context, create_shared_table_with_public_policy, row, unique_namespace,
};
use kalamdb_commons::{
    conversions::arrow_json_conversion::record_batch_to_json_rows,
    models::{
        pg_operations::{DeleteRequest, InsertRequest, ScanRequest, UpdateRequest},
        TableId, UserId,
    },
    TableType,
};
use kalamdb_pg::OperationExecutor;
use kalamdb_pg_bridge::OperationService;

async fn scan_names(
    service: &OperationService,
    table_id: &TableId,
    session_id: &str,
    user_id: &UserId,
) -> Vec<String> {
    let result = service
        .execute_scan(ScanRequest {
            table_id: table_id.clone(),
            table_type: TableType::Shared,
            session_id: Some(session_id.to_string()),
            columns: vec![],
            limit: None,
            user_id: Some(user_id.clone()),
            filters: vec![],
        })
        .await
        .expect("scan succeeds");

    let mut names = Vec::new();
    for batch in result.batches {
        for row in record_batch_to_json_rows(&batch).expect("json rows") {
            if let Some(name) = row.get("name").and_then(|value| value.as_str()) {
                names.push(name.to_string());
            }
        }
    }
    names
}

#[tokio::test]
#[ntest::timeout(10000)]
async fn snapshot_isolation_hides_later_commits_from_open_transaction() {
    let (app_ctx, _test_db) = create_cluster_app_context().await;
    let service = OperationService::new(Arc::clone(&app_ctx));
    let table_id = create_shared_table_with_public_policy(
        &app_ctx,
        &unique_namespace("snapshot_isolation_core"),
        "items",
    )
    .await;
    let user_id = UserId::new("snapshot-user");

    let session_b = "pg-5101-1a2b";
    let session_a = "pg-5102-1a2c";
    let observer_session = "pg-5103-1a2d";

    let transaction_id = service
        .begin_transaction(session_b)
        .await
        .expect("begin transaction succeeds")
        .expect("transaction id returned");
    assert!(!transaction_id.as_str().is_empty());

    assert!(scan_names(&service, &table_id, session_b, &user_id).await.is_empty());

    service
        .execute_insert(InsertRequest {
            table_id: table_id.clone(),
            table_type: TableType::Shared,
            session_id: Some(session_a.to_string()),
            user_id: Some(user_id.clone()),
            rows: vec![row(1, "later")],
        })
        .await
        .expect("autocommit insert succeeds");

    assert!(scan_names(&service, &table_id, session_b, &user_id).await.is_empty());

    let observer_rows = scan_names(&service, &table_id, observer_session, &user_id).await;
    assert_eq!(observer_rows, vec!["later".to_string()]);

    service
        .rollback_transaction(session_b, &transaction_id)
        .await
        .expect("rollback succeeds");
}

#[tokio::test]
#[ntest::timeout(15000)]
async fn concurrent_update_and_delete_keep_hot_rows_visible_until_rollback() {
    let (app_ctx, _test_db) = create_cluster_app_context().await;
    let service = OperationService::new(Arc::clone(&app_ctx));
    let table_id = create_shared_table_with_public_policy(
        &app_ctx,
        &unique_namespace("snapshot_replace"),
        "items",
    )
    .await;
    let user = UserId::new("snapshot-user");
    let reader = "pg-5201-1a2b";
    let writer = "pg-5202-1a2c";
    service
        .execute_insert(InsertRequest {
            table_id: table_id.clone(),
            table_type: TableType::Shared,
            session_id: Some(writer.into()),
            user_id: Some(user.clone()),
            rows: vec![row(1, "old"), row(2, "other")],
        })
        .await
        .unwrap();
    let tx = service.begin_transaction(reader).await.unwrap().unwrap();
    let mut before = scan_names(&service, &table_id, reader, &user).await;
    before.sort();
    assert_eq!(before, ["old", "other"]);
    let mut change = row(1, "new");
    change.values.remove("id");
    service
        .execute_update(UpdateRequest {
            table_id: table_id.clone(),
            table_type: TableType::Shared,
            session_id: Some(writer.into()),
            user_id: Some(user.clone()),
            pk_value: "1".into(),
            updates: vec![change],
        })
        .await
        .unwrap();
    service
        .execute_delete(DeleteRequest {
            table_id: table_id.clone(),
            table_type: TableType::Shared,
            session_id: Some(writer.into()),
            user_id: Some(user.clone()),
            pk_value: "2".into(),
        })
        .await
        .unwrap();
    let mut during = scan_names(&service, &table_id, reader, &user).await;
    during.sort();
    assert_eq!(during, before);
    assert_eq!(scan_names(&service, &table_id, writer, &user).await, ["new"]);
    service.rollback_transaction(reader, &tx).await.unwrap();
    assert_eq!(scan_names(&service, &table_id, reader, &user).await, ["new"]);
}
