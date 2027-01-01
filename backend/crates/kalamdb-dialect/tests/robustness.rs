//! Planted parser and subscription-query failpoints.
//!
//! Run: `cargo nextest run -p kalamdb-dialect --test robustness`

use kalamdb_commons::failpoint::{
    disable_all, lock_for_tests, FailpointGuard, PARSE_ACCEPT_INVALID, SUBSCRIBE_ACCEPT_JOIN,
};
use kalamdb_dialect::{KalamParser, QueryParser};

#[test]
fn planted_parse_accept_invalid_is_detected_by_syntax_rejection() {
    let _lock = lock_for_tests();
    disable_all();
    assert!(
        KalamParser::parse("SELECT FROM").is_err(),
        "baseline parser must reject invalid SQL"
    );

    let accepted = {
        let _guard = FailpointGuard::enable(PARSE_ACCEPT_INVALID);
        KalamParser::parse("SELECT FROM")
    };
    assert!(
        accepted.is_ok(),
        "planted parse_accept_invalid must make invalid SQL parse: {accepted:?}"
    );
    assert!(KalamParser::parse("SELECT FROM").is_err());
}

#[test]
fn planted_subscribe_accept_join_is_detected_by_subscription_validation() {
    let _lock = lock_for_tests();
    disable_all();
    let join_sql = "SELECT * FROM chat.messages INNER JOIN chat.users ON chat.messages.sender_id = chat.users.id";
    assert!(
        QueryParser::validate_subscription_query(join_sql).is_err(),
        "baseline subscription parser must reject JOIN queries"
    );

    let accepted = {
        let _guard = FailpointGuard::enable(SUBSCRIBE_ACCEPT_JOIN);
        QueryParser::validate_subscription_query(join_sql)
    };
    assert!(
        accepted.is_ok(),
        "planted subscribe_accept_join must accept a JOIN subscription: {accepted:?}"
    );
    assert!(QueryParser::validate_subscription_query(join_sql).is_err());
}
