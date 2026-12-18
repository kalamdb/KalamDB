//! SQL for the shared-table tier run.
//!
//! Tests 1, 2, and 3 insert. Tests 4, 8, and 12 then read, update, and delete
//! those just-inserted primary keys, so the measured statements stay on the hot
//! rows and do not scan the Parquet archive.

const WORDS: [&str; 20] = [
    "one",
    "two",
    "three",
    "four",
    "five",
    "six",
    "seven",
    "eight",
    "nine",
    "ten",
    "eleven",
    "twelve",
    "thirteen",
    "fourteen",
    "fifteen",
    "sixteen",
    "seventeen",
    "eighteen",
    "nineteen",
    "twenty",
];

pub const PHASE_IDS: [&str; 6] = ["1", "2", "3", "4", "8", "12"];
pub const SCALE_TABLE: &str = "bench.speed";
pub const INDEX_TABLE: &str = "bench.speed_idx";
pub const SCALE_FLUSH_KEY: &str = "flush-bench-speed";
pub const INDEX_FLUSH_KEY: &str = "flush-bench-speed_idx";

pub fn setup_sql(flush_rows: u64) -> Vec<String> {
    let policy = format!("rows:{flush_rows}");
    vec![
        "CREATE SCHEMA IF NOT EXISTS bench".to_string(),
        "DROP TABLE IF EXISTS bench.speed_idx".to_string(),
        "DROP TABLE IF EXISTS bench.speed".to_string(),
        format!(
            "CREATE TABLE bench.speed (a BIGINT PRIMARY KEY, b INT, c VARCHAR(100)) WITH (TYPE = \
             'SHARED', FLUSH_POLICY = '{policy}')"
        ),
        format!(
            "CREATE TABLE bench.speed_idx (a BIGINT PRIMARY KEY, b INT, c VARCHAR(100)) WITH \
             (TYPE = 'SHARED', FLUSH_POLICY = '{policy}')"
        ),
        "CREATE INDEX speed_idx_c ON bench.speed_idx (c)".to_string(),
    ]
}

pub fn insert_batch(table: &str, start: i64, count: u64) -> String {
    let mut sql = format!("INSERT INTO {table} (a, b, c) VALUES ");
    for offset in 0..count {
        if offset > 0 {
            sql.push_str(", ");
        }
        push_tuple(&mut sql, start + offset as i64);
    }
    sql
}

pub fn insert_script(table: &str, start: i64, count: u64, transactional: bool) -> String {
    let mut sql = String::new();
    if transactional {
        sql.push_str("BEGIN;\n");
    }
    for offset in 0..count {
        let a = start + offset as i64;
        let (b, word) = payload(a);
        sql.push_str(&format!("INSERT INTO {table} (a, b, c) VALUES ({a}, {b}, '{word}');\n"));
    }
    if transactional {
        sql.push_str("COMMIT;\n");
    }
    sql
}

pub fn select_latest_script(table: &str, start: i64, count: u64) -> String {
    point_script(start, count, |key| {
        format!("SELECT a, b, c FROM {table} WHERE a = {key};\n")
    })
}

pub fn update_latest_script(table: &str, start: i64, count: u64) -> String {
    point_script(start, count, |key| {
        format!("UPDATE {table} SET b = b + 1 WHERE a = {key};\n")
    })
}

pub fn delete_latest_script(table: &str, start: i64, count: u64) -> String {
    point_script(start, count, |key| format!("DELETE FROM {table} WHERE a = {key};\n"))
}

fn point_script(start: i64, count: u64, statement: impl Fn(i64) -> String) -> String {
    let mut sql = String::from("BEGIN;\n");
    for offset in 0..count {
        sql.push_str(&statement(start + offset as i64));
    }
    sql.push_str("COMMIT;\n");
    sql
}

fn push_tuple(sql: &mut String, a: i64) {
    let (b, word) = payload(a);
    sql.push_str(&format!("({a}, {b}, '{word}')"));
}

fn payload(a: i64) -> (i64, &'static str) {
    let b = a.rem_euclid(100_000);
    let word = WORDS[(b as usize) % WORDS.len()];
    (b, word)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn setup_creates_two_shared_tables_with_the_flush_policy() {
        let sql = setup_sql(100_000);
        let joined = sql.join("\n");
        assert!(joined.contains("TYPE = 'SHARED'"));
        assert!(joined.contains("FLUSH_POLICY = 'rows:100000'"));
        assert!(joined.contains("CREATE INDEX speed_idx_c ON bench.speed_idx (c)"));
        assert_eq!(sql.iter().filter(|statement| statement.contains("DROP TABLE")).count(), 2);
    }

    #[test]
    fn insert_scripts_match_the_pgwire_speed_shapes() {
        let single = insert_script(SCALE_TABLE, 1, 2, false);
        assert_eq!(single.matches("INSERT INTO").count(), 2);
        assert!(!single.contains("BEGIN"));
        assert!(single.contains("(1, 1, 'two')"));

        let txn = insert_script(SCALE_TABLE, 10, 1, true);
        assert!(txn.starts_with("BEGIN;\n"));
        assert!(txn.ends_with("COMMIT;\n"));
        assert_eq!(txn.matches("INSERT INTO").count(), 1);

        let batch = insert_batch(SCALE_TABLE, 1, 2);
        assert_eq!(batch.matches("INSERT INTO").count(), 1);
        assert!(batch.contains("(1, 1, 'two')"));
        assert!(batch.contains("(2, 2, 'three')"));
    }

    #[test]
    fn latest_row_scripts_use_primary_key_equality() {
        let selects = select_latest_script(SCALE_TABLE, 50, 2);
        assert!(selects.contains("SELECT a, b, c FROM bench.speed WHERE a = 50;"));
        assert!(selects.contains("WHERE a = 51;"));
        assert!(!selects.contains("LIKE"));
        assert!(selects.starts_with("BEGIN;\n"));
        assert!(selects.ends_with("COMMIT;\n"));

        let updates = update_latest_script(SCALE_TABLE, 50, 1);
        assert!(updates.contains("UPDATE bench.speed SET b = b + 1 WHERE a = 50;"));

        let deletes = delete_latest_script(SCALE_TABLE, 40, 2);
        assert_eq!(deletes.matches("DELETE FROM").count(), 2);
        assert!(deletes.contains("WHERE a = 40;"));
        assert!(deletes.contains("WHERE a = 41;"));
    }
}
