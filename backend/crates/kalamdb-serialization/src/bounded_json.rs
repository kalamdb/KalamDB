//! Resource-bounded decoding of untrusted JSON request bodies.

use std::io::{Cursor, Read};

use serde::de::DeserializeOwned;
use serde_json::Value;

use crate::{DomainDecodeBudget, Result, SerializationError};

// Conservative charge per structural token for Value slots, map entries,
// container bookkeeping and growth slack. Not an exact heap measurement.
const ESTIMATED_BYTES_PER_TOKEN: usize = 256;

/// Decode JSON only after checking wire size, nesting, structural complexity
/// and estimated decoded allocation using the binary domain decoder's budget.
///
/// The preflight scan does not allocate or recurse. It ignores punctuation
/// inside strings, including escaped quotes. Serde remains responsible for
/// full grammar, UTF-8, numbers and escape validation.
pub fn decode_bounded_json(bytes: &[u8], budget: DomainDecodeBudget) -> Result<Value> {
    decode_bounded_json_as(bytes, budget)
}

/// Decode directly into a typed request without allocating an intermediate
/// JSON Value tree. All public JSON surfaces use the same preflight.
pub fn decode_bounded_json_as<T: DeserializeOwned>(
    bytes: &[u8],
    budget: DomainDecodeBudget,
) -> Result<T> {
    validate_json_budget(bytes, budget)?;
    // Deserialize only through a reader capped at the validated wire budget so
    // the parser cannot read past what the preflight already accepted.
    // codeql[rust/unsafe-deserialization]: wire size, nesting, and structural
    // complexity are enforced by validate_json_budget before this deserialize.
    let mut limited = Cursor::new(bytes).take(budget.max_wire_bytes as u64);
    serde_json::from_reader(&mut limited)
        .map_err(|error| SerializationError::Decode(error.to_string()))
}

pub fn validate_json_budget(bytes: &[u8], budget: DomainDecodeBudget) -> Result<()> {
    if bytes.len() > budget.max_wire_bytes {
        return Err(SerializationError::Decode("JSON wire size limit exceeded".into()));
    }

    // Reserve room for owned string data and temporary unescaping storage.
    // The wire limit also bounds the linear preflight work.
    let structural_bytes = budget
        .max_decoded_bytes
        .checked_sub(bytes.len().saturating_mul(2))
        .ok_or_else(|| SerializationError::Decode("JSON decoded byte budget exceeded".into()))?;
    let token_limit = budget
        .max_elements
        .min(budget.max_work)
        .min(structural_bytes / ESTIMATED_BYTES_PER_TOKEN);

    // Count the root and each opening container and separator outside strings.
    // For valid JSON this bounds values and object keys (including duplicates)
    // before collections are allocated. Empty containers are overcharged.
    let mut tokens = 1usize;
    if tokens > token_limit {
        return Err(SerializationError::Decode("JSON structural budget exceeded".into()));
    }

    let mut depth = 0usize;
    let mut in_string = false;
    let mut escaped = false;
    for &byte in bytes {
        if in_string {
            if escaped {
                escaped = false;
            } else if byte == b'\\' {
                escaped = true;
            } else if byte == b'"' {
                in_string = false;
            }
            continue;
        }

        match byte {
            b'"' => {
                in_string = true;
                continue;
            },
            b'[' | b'{' => {
                depth += 1;
                if depth > budget.max_depth {
                    return Err(SerializationError::Decode("JSON nesting limit exceeded".into()));
                }
            },
            b']' | b'}' => {
                if depth == 0 {
                    return Err(SerializationError::Decode("unbalanced JSON container".into()));
                }
                depth -= 1;
                continue;
            },
            b',' | b':' => {},
            _ => continue,
        }

        tokens += 1;
        if tokens > token_limit {
            return Err(SerializationError::Decode("JSON structural budget exceeded".into()));
        }
    }

    if in_string || depth != 0 {
        return Err(SerializationError::Decode("unterminated JSON value".into()));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn assert_rejected(bytes: &[u8], budget: DomainDecodeBudget, reason: &str) {
        let error = decode_bounded_json(bytes, budget).expect_err("invalid or over-budget JSON");
        assert!(error.to_string().contains(reason), "expected {reason}, got {error}");
    }

    #[test]
    fn bounded_json_preserves_procedure_argument_shapes() {
        for bytes in [
            &b"null"[..],
            &b"[]"[..],
            &b"{}"[..],
            &b"[1,true,null,\"text\"]"[..],
            &br#"{"body":{"text":"hello","nested":[1,2,3]}}"#[..],
            &br#"{"epoch":1,"arguments":{"body":{"city":"Paris"}}}"#[..],
        ] {
            assert_eq!(
                decode_bounded_json(bytes, DomainDecodeBudget::default()).unwrap(),
                serde_json::from_slice::<Value>(bytes).unwrap()
            );
        }
    }

    #[test]
    fn typed_decoder_enforces_the_same_budget_without_a_value_tree() {
        #[derive(Debug, PartialEq, serde::Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Request {
            values: Vec<u32>,
        }
        let bytes = br#"{"values":[1,2]}"#;
        let budget = DomainDecodeBudget::default();
        assert_eq!(
            decode_bounded_json_as::<Request>(bytes, budget).unwrap(),
            Request { values: vec![1, 2] }
        );
        assert!(decode_bounded_json_as::<Request>(
            bytes,
            DomainDecodeBudget {
                max_depth: 1,
                ..budget
            },
        )
        .is_err());
        assert!(
            decode_bounded_json_as::<Request>(br#"{"values":[],"extra":true}"#, budget,).is_err()
        );
    }

    #[test]
    fn bounded_json_rejects_wire_overflow_before_parsing() {
        let budget = DomainDecodeBudget {
            max_wire_bytes: 4,
            ..DomainDecodeBudget::default()
        };
        assert_eq!(decode_bounded_json(b"null", budget).unwrap(), Value::Null);
        assert_rejected(b"null ", budget, "wire size limit");
    }

    #[test]
    fn bounded_json_checks_nesting_and_escaped_punctuation() {
        let budget = DomainDecodeBudget {
            max_depth: 2,
            ..DomainDecodeBudget::default()
        };
        assert_eq!(
            decode_bounded_json(br#"{"text":"[{},:] \"quoted\" \\","list":[1]}"#, budget).unwrap(),
            json!({"text": "[{},:] \"quoted\" \\", "list": [1]})
        );
        assert_rejected(b"[[[0]]]", budget, "nesting limit");
        assert_rejected(br#"{"a":{"b":{"c":null}}}"#, budget, "nesting limit");
    }

    #[test]
    fn bounded_json_rejects_wide_arrays_objects_and_duplicate_keys() {
        let budget = DomainDecodeBudget {
            max_elements: 4,
            ..DomainDecodeBudget::default()
        };
        assert_eq!(decode_bounded_json(b"[1,2,3]", budget).unwrap(), json!([1, 2, 3]));
        assert_rejected(b"[1,2,3,4]", budget, "structural budget");
        assert_rejected(br#"{"a":1,"b":2}"#, budget, "structural budget");
        assert_rejected(br#"{"a":1,"a":2}"#, budget, "structural budget");
    }

    #[test]
    fn bounded_json_charges_work_and_estimated_allocations() {
        let work_budget = DomainDecodeBudget {
            max_work: 2,
            ..DomainDecodeBudget::default()
        };
        assert_rejected(b"[1,2]", work_budget, "structural budget");

        let bytes = b"[1,2]";
        let required = bytes.len() * 2 + 3 * ESTIMATED_BYTES_PER_TOKEN;
        let decoded_budget = DomainDecodeBudget {
            max_decoded_bytes: required,
            ..DomainDecodeBudget::default()
        };
        assert_eq!(decode_bounded_json(bytes, decoded_budget).unwrap(), json!([1, 2]));
        assert_rejected(
            bytes,
            DomainDecodeBudget {
                max_decoded_bytes: required - 1,
                ..decoded_budget
            },
            "structural budget",
        );
        assert_rejected(
            b"null",
            DomainDecodeBudget {
                max_decoded_bytes: 1,
                ..decoded_budget
            },
            "decoded byte budget",
        );
    }

    #[test]
    fn bounded_json_still_rejects_invalid_syntax_and_utf8() {
        for bytes in [
            &b""[..],
            &b"null true"[..],
            &b"[1,]"[..],
            &b"{]"[..],
            &b"]"[..],
            &b"\"unterminated"[..],
            &b"\"\\q\""[..],
            &b"\"\xff\""[..],
        ] {
            assert!(decode_bounded_json(bytes, DomainDecodeBudget::default()).is_err());
        }
    }
}
