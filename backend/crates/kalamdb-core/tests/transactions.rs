//! Linked together so CI does not link the full engine once per source file.

#[path = "support/mod.rs"]
mod support;

#[path = "transactions/snapshot_isolation.rs"]
mod snapshot_isolation;
#[path = "transactions/sql_insert_transaction_semantics.rs"]
mod sql_insert_transaction_semantics;
#[path = "transactions/sql_transaction_commit.rs"]
mod sql_transaction_commit;
#[path = "transactions/sql_transaction_multi_block.rs"]
mod sql_transaction_multi_block;
#[path = "transactions/sql_transaction_nested_begin.rs"]
mod sql_transaction_nested_begin;
#[path = "transactions/sql_transaction_rollback.rs"]
mod sql_transaction_rollback;
#[path = "transactions/sql_transaction_unclosed.rs"]
mod sql_transaction_unclosed;
#[path = "transactions/system_transactions_view.rs"]
mod system_transactions_view;
#[path = "transactions/transaction_buffer_limit.rs"]
mod transaction_buffer_limit;
#[path = "transactions/transaction_cluster_failover.rs"]
mod transaction_cluster_failover;
#[path = "transactions/transaction_cluster_group_rejection.rs"]
mod transaction_cluster_group_rejection;
#[path = "transactions/transaction_commit_live_fanout.rs"]
mod transaction_commit_live_fanout;
#[path = "transactions/transaction_commit_replay.rs"]
mod transaction_commit_replay;
#[path = "transactions/transaction_ddl_rejection.rs"]
mod transaction_ddl_rejection;
#[path = "transactions/transaction_races.rs"]
mod transaction_races;
#[path = "transactions/transaction_stream_table_rejection.rs"]
mod transaction_stream_table_rejection;
#[path = "transactions/transaction_timeout.rs"]
mod transaction_timeout;
#[path = "transactions/transaction_user_batch_commit.rs"]
mod transaction_user_batch_commit;
