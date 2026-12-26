//! Convert PostgreSQL wire bind parameters into DataFusion `ScalarValue`s.

use std::fmt::Write;

use chrono::{DateTime, FixedOffset, NaiveDate, NaiveDateTime, NaiveTime};
use kalamdb_core::sql::ScalarValue;
use pgwire::{
    api::{portal::Portal, Type},
    error::{PgWireError, PgWireResult},
};

/// Decode all portal parameters as DataFusion scalars.
///
/// DBeaver and other clients typically send metadata filters as text (`$1` = schema name).
pub fn portal_parameters_to_scalar_values<S>(
    portal: &Portal<S>,
    parameter_types: &[Type],
) -> PgWireResult<Vec<ScalarValue>>
where
    S: Clone,
{
    let mut values = Vec::with_capacity(portal.parameter_len());
    for index in 0..portal.parameter_len() {
        let parameter_type = parameter_types.get(index).unwrap_or(&Type::TEXT);
        values.push(parse_portal_parameter(portal, index, parameter_type)?);
    }
    Ok(values)
}

fn parse_portal_parameter<S>(
    portal: &Portal<S>,
    index: usize,
    parameter_type: &Type,
) -> PgWireResult<ScalarValue>
where
    S: Clone,
{
    match *parameter_type {
        Type::OID => {
            let value: Option<u32> = portal.parameter(index, &Type::OID)?;
            Ok(ScalarValue::Int64(value.map(i64::from)))
        },
        Type::BOOL => {
            let value: Option<bool> = portal.parameter(index, &Type::BOOL)?;
            Ok(value.map_or(ScalarValue::Null, |value| ScalarValue::Boolean(Some(value))))
        },
        // JDBC `setInt` binds INT4 (4 bytes). DataFusion often infers INT8 for
        // integer placeholders, which then fails with "failed to fill whole buffer".
        Type::INT2 | Type::INT4 | Type::INT8 => decode_integer_parameter(portal, index),
        Type::UUID => {
            let binary = portal.parameter_format.is_binary(index);
            if binary {
                let value = portal.parameter::<Vec<u8>>(index, &Type::BYTEA)?;
                uuid_parameter(value.as_deref(), true)
            } else {
                let value = portal.parameter::<String>(index, &Type::TEXT)?;
                uuid_parameter(value.as_deref().map(str::as_bytes), false)
            }
        },
        Type::NUMERIC if portal.parameter_format.is_binary(index) => {
            let value = portal.parameter::<Vec<u8>>(index, &Type::BYTEA)?;
            match value {
                None => Ok(ScalarValue::Null),
                Some(bytes) => numeric_to_text(&bytes)
                    .map(|value| ScalarValue::Utf8(Some(value)))
                    .map_err(|error| PgWireError::FailedToParseParameter(error.into())),
            }
        },
        Type::DATE if portal.parameter_format.is_binary(index) => {
            let value = portal.parameter::<NaiveDate>(index, &Type::DATE)?;
            Ok(text_scalar(value.map(|value| value.to_string())))
        },
        Type::TIME if portal.parameter_format.is_binary(index) => {
            let value = portal.parameter::<NaiveTime>(index, &Type::TIME)?;
            Ok(text_scalar(value.map(|value| value.to_string())))
        },
        Type::TIMESTAMP if portal.parameter_format.is_binary(index) => {
            let value = portal.parameter::<NaiveDateTime>(index, &Type::TIMESTAMP)?;
            Ok(text_scalar(value.map(|value| value.to_string())))
        },
        Type::TIMESTAMPTZ if portal.parameter_format.is_binary(index) => {
            let value = portal.parameter::<DateTime<FixedOffset>>(index, &Type::TIMESTAMPTZ)?;
            Ok(text_scalar(value.map(|value| value.to_rfc3339())))
        },
        Type::FLOAT4 => {
            let value: Option<f32> = portal.parameter(index, &Type::FLOAT4)?;
            Ok(value.map_or(ScalarValue::Null, |value| ScalarValue::Float32(Some(value))))
        },
        Type::FLOAT8 => {
            let value: Option<f64> = portal.parameter(index, &Type::FLOAT8)?;
            Ok(value.map_or(ScalarValue::Null, |value| ScalarValue::Float64(Some(value))))
        },
        _ => {
            let text: Option<String> = portal.parameter(index, &Type::TEXT)?;
            Ok(text_scalar(text))
        },
    }
}

fn decode_integer_parameter<S>(portal: &Portal<S>, index: usize) -> PgWireResult<ScalarValue>
where
    S: Clone,
{
    if let Ok(value) = portal.parameter::<i32>(index, &Type::INT4) {
        return Ok(value.map_or(ScalarValue::Null, |value| ScalarValue::Int32(Some(value))));
    }
    if let Ok(value) = portal.parameter::<i64>(index, &Type::INT8) {
        return Ok(value.map_or(ScalarValue::Null, |value| ScalarValue::Int64(Some(value))));
    }
    if let Ok(value) = portal.parameter::<i16>(index, &Type::INT2) {
        return Ok(value.map_or(ScalarValue::Null, |value| ScalarValue::Int16(Some(value))));
    }
    let text: Option<String> = portal.parameter(index, &Type::TEXT)?;
    Ok(text_scalar(text))
}

/// Preserve the declared UUID type even inside row constructors. DataFusion
/// cannot infer an individual placeholder's type from a composite IN predicate.
fn uuid_parameter(value: Option<&[u8]>, binary: bool) -> PgWireResult<ScalarValue> {
    let Some(raw) = value else {
        return Ok(ScalarValue::FixedSizeBinary(16, None));
    };
    let id = if binary {
        uuid::Uuid::from_slice(raw)
    } else {
        uuid::Uuid::try_parse_ascii(raw)
    }
    .map_err(|error| PgWireError::FailedToParseParameter(Box::new(error)))?;
    Ok(ScalarValue::FixedSizeBinary(16, Some(id.into_bytes().to_vec())))
}

fn text_scalar(value: Option<String>) -> ScalarValue {
    value.map_or(ScalarValue::Null, |value| ScalarValue::Utf8(Some(value)))
}

/// PostgreSQL NUMERIC uses signed base-10,000 groups and a separate decimal scale.
/// Keep the exact value as text for Kalam's existing target-column coercion.
fn numeric_to_text(bytes: &[u8]) -> Result<String, &'static str> {
    let &[n1, n2, w1, w2, s1, s2, d1, d2, ref digits @ ..] = bytes else {
        return Err("incomplete binary NUMERIC header");
    };
    let count = usize::from(u16::from_be_bytes([n1, n2]));
    let weight = i32::from(i16::from_be_bytes([w1, w2]));
    let sign = u16::from_be_bytes([s1, s2]);
    let scale = usize::from(u16::from_be_bytes([d1, d2]));
    if digits.len() != count * 2 || scale > 0x3fff {
        return Err("invalid binary NUMERIC length or scale");
    }
    if sign != 0 && sign != 0x4000 {
        return Err("non-finite binary NUMERIC is unsupported");
    }
    let groups = digits
        .as_chunks::<2>()
        .0
        .iter()
        .map(|pair| u16::from_be_bytes(*pair))
        .collect::<Vec<_>>();
    if groups.iter().any(|digit| *digit >= 10_000) {
        return Err("invalid binary NUMERIC digit");
    }
    let group_at = |exponent| {
        usize::try_from(weight - exponent)
            .ok()
            .and_then(|index| groups.get(index).copied())
            .unwrap_or(0)
    };
    let mut value = String::new();
    if sign == 0x4000 && groups.iter().any(|digit| *digit != 0) {
        value.push('-');
    }
    let leading = weight.max(0);
    write!(value, "{}", group_at(leading)).expect("writing to String cannot fail");
    for exponent in (0..leading).rev() {
        write!(value, "{:04}", group_at(exponent)).expect("writing to String cannot fail");
    }
    if scale != 0 {
        value.push('.');
        let fractional_start = value.len();
        for group in 1..=scale.div_ceil(4) {
            write!(value, "{:04}", group_at(-(group as i32)))
                .expect("writing to String cannot fail");
        }
        value.truncate(fractional_start + scale);
    }
    Ok(value)
}

#[cfg(test)]
mod tests {
    use super::{numeric_to_text, uuid_parameter, ScalarValue};
    use arrow::array::{FixedSizeBinaryArray, StringArray};
    use arrow::record_batch::RecordBatch;
    use datafusion::prelude::SessionContext;

    #[tokio::test]
    async fn uuid_bind_in_composite_key_lookup() {
        let id = uuid::Uuid::from_u128(42);
        let ctx = SessionContext::new();
        let batch = RecordBatch::try_from_iter(vec![
            (
                "chat",
                std::sync::Arc::new(StringArray::from(vec!["room"])) as arrow::array::ArrayRef,
            ),
            (
                "msg",
                std::sync::Arc::new(
                    FixedSizeBinaryArray::try_from_iter([id.as_bytes()].into_iter()).unwrap(),
                ),
            ),
        ])
        .unwrap();
        ctx.register_batch("stars", batch).unwrap();
        for binary in [true, false] {
            let text = id.to_string();
            let bytes: &[u8] = if binary {
                id.as_bytes()
            } else {
                text.as_bytes()
            };
            let param = uuid_parameter(Some(bytes), binary).unwrap();
            let result = ctx
                .sql("SELECT chat FROM stars WHERE (chat, msg) IN (($1, $2))")
                .await
                .unwrap()
                .with_param_values(vec![ScalarValue::Utf8(Some("room".into())), param])
                .unwrap()
                .collect()
                .await
                .unwrap();
            assert_eq!(result.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
            assert_eq!(
                uuid_parameter(None, binary).unwrap(),
                ScalarValue::FixedSizeBinary(16, None)
            );
            assert!(uuid_parameter(Some(b"bad"), binary).is_err());
        }
    }

    #[test]
    fn numeric_binary_bind_preserves_scale_weight_and_sign() {
        assert_eq!(
            numeric_to_text(&[0, 2, 0, 0, 0, 0, 0, 4, 0, 123, 17, 215]),
            Ok("123.4567".to_owned())
        );
        assert_eq!(
            numeric_to_text(&[0, 1, 255, 254, 64, 0, 0, 6, 0, 100]),
            Ok("-0.000001".to_owned())
        );
        assert_eq!(numeric_to_text(&[0, 1, 0, 1, 0, 0, 0, 3, 0, 1]), Ok("10000.000".to_owned()));
        assert!(numeric_to_text(&[0, 1, 0, 0, 0, 0, 0, 0]).is_err());
        assert!(numeric_to_text(&[0, 1, 0, 0, 0, 0, 0, 0, 39, 16]).is_err());
    }
}
