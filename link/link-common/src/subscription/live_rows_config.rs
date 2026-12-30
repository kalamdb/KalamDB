use super::SubscriptionOptions;

/// Configuration for live-query row materialization.
#[derive(Debug, Clone, Default)]
pub struct LiveRowsConfig {
    /// Maximum number of rows to retain in the materialized result set.
    ///
    /// When set, the newest rows are kept and older rows are discarded.
    /// This is distinct from startup rewind settings such as `last_rows` and
    /// `batch_size`, which only affect the initial snapshot sent by the server.
    pub limit: Option<usize>,
    /// Column names that together identify a stable row.
    ///
    /// When omitted, live row materialization falls back to the `id` column.
    pub key_columns: Option<Vec<String>>,
}

impl LiveRowsConfig {
    #[doc(hidden)]
    pub fn supports_join(&self, options: Option<&SubscriptionOptions>) -> bool {
        self.limit.is_none()
            && self.key_columns.is_none()
            && options.is_some_and(|o| o.auto_fetch_batches != Some(false))
    }

    pub(crate) fn normalized_key_columns(&self) -> Vec<String> {
        let mut normalized =
            Vec::with_capacity(self.key_columns.as_ref().map_or(1, |columns| columns.len().max(1)));

        if let Some(columns) = &self.key_columns {
            for column in columns {
                let trimmed = column.trim();
                if trimmed.is_empty() {
                    continue;
                }

                let normalized_column = trimmed.to_ascii_lowercase();

                if normalized.iter().any(|existing| existing == &normalized_column) {
                    continue;
                }

                normalized.push(normalized_column);
            }
        }

        if normalized.is_empty() {
            normalized.push("id".to_string());
        }

        normalized
    }
}

#[cfg(test)]
mod tests {
    use super::{LiveRowsConfig, SubscriptionOptions};

    #[test]
    fn join_requires_complete_automatically_paged_sources() {
        let view = LiveRowsConfig::default();
        let mut options = SubscriptionOptions::default();
        assert!(view.supports_join(Some(&options)));
        assert!(!view.supports_join(None));
        options.auto_fetch_batches = Some(false);
        assert!(!view.supports_join(Some(&options)));
        options.auto_fetch_batches = Some(true);
        assert!(view.supports_join(Some(&options)));
        for custom in [
            LiveRowsConfig {
                limit: Some(10),
                ..Default::default()
            },
            LiveRowsConfig {
                key_columns: Some(vec!["id".into()]),
                ..Default::default()
            },
        ] {
            assert!(!custom.supports_join(Some(&options)));
        }
    }
}
