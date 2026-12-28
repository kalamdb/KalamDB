use kalamdb_commons::models::rows::StoredScalarValue;
use kalamdb_system::ColumnStats;

/// Decode stored integer bounds once per range. Numeric-looking text keys
/// must retain their column's lexical ordering.
pub(super) enum KeyRange<'a> {
    Integer(i64, i64),
    Unsigned(u64, u64),
    Text(&'a str, &'a str),
}

impl<'a> KeyRange<'a> {
    pub(super) fn from_stats(stats: &'a ColumnStats) -> Option<Self> {
        match (stats.min.as_ref()?, stats.max.as_ref()?) {
            (StoredScalarValue::Utf8(Some(lo)), StoredScalarValue::Utf8(Some(hi)))
            | (StoredScalarValue::LargeUtf8(Some(lo)), StoredScalarValue::LargeUtf8(Some(hi))) => {
                (lo <= hi).then_some(Self::Text(lo, hi))
            },
            (StoredScalarValue::UInt64(Some(lo)), StoredScalarValue::UInt64(Some(hi))) => {
                let (lo, hi) = (lo.parse().ok()?, hi.parse().ok()?);
                (lo <= hi).then_some(Self::Unsigned(lo, hi))
            },
            _ => {
                let (lo, hi) = (stats.min_as_i64()?, stats.max_as_i64()?);
                (lo <= hi).then_some(Self::Integer(lo, hi))
            },
        }
    }

    pub(super) fn may_contain(&self, key: &str) -> bool {
        match *self {
            Self::Integer(lo, hi) => key.parse::<i64>().map_or(true, |v| lo <= v && v <= hi),
            Self::Unsigned(lo, hi) => key.parse::<u64>().map_or(true, |v| lo <= v && v <= hi),
            Self::Text(lo, hi) => lo <= key && key <= hi,
        }
    }

    /// An unparseable key must never prove that the entire batch is absent.
    pub(super) fn overlaps_batch(&self, keys: &[String]) -> bool {
        match *self {
            Self::Integer(lo, hi) => overlaps(lo, hi, keys.iter().map(|k| k.parse::<i64>().ok())),
            Self::Unsigned(lo, hi) => overlaps(lo, hi, keys.iter().map(|k| k.parse::<u64>().ok())),
            Self::Text(lo, hi) => overlaps(lo, hi, keys.iter().map(|k| Some(k.as_str()))),
        }
    }
}

fn overlaps<T: Ord + Copy>(lo: T, hi: T, mut keys: impl Iterator<Item = Option<T>>) -> bool {
    let Some(Some(first)) = keys.next() else {
        return true;
    };
    let mut min = first;
    let mut max = first;
    for key in keys {
        let Some(key) = key else {
            return true;
        };
        min = min.min(key);
        max = max.max(key);
    }
    min <= hi && max >= lo
}
