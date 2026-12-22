//! PostgreSQL json_agg uses ARRAY_AGG for ordering and distributed merge.
//! Encode only the final list, keeping SQL NULL for a group without rows.
use std::sync::Arc;

use datafusion::{
    arrow::{
        array::ArrayRef,
        datatypes::{DataType, Field, FieldRef},
        json::writer::{make_encoder, EncoderOptions},
    },
    error::{DataFusionError, Result},
    functions_aggregate::array_agg::ArrayAgg,
    logical_expr::{
        function::{AccumulatorArgs, StateFieldsArgs},
        Accumulator, AggregateUDFImpl, Signature,
    },
    scalar::ScalarValue,
};

#[derive(Debug, Default, PartialEq, Eq, Hash)]
pub struct JsonAgg(ArrayAgg);

impl AggregateUDFImpl for JsonAgg {
    fn name(&self) -> &str {
        "json_agg"
    }

    fn signature(&self) -> &Signature {
        self.0.signature()
    }

    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(DataType::Utf8)
    }

    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        self.0.state_fields(args)
    }

    fn accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        Ok(Box::new(JsonAccumulator(self.0.accumulator(args)?)))
    }
}

#[derive(Debug)]
struct JsonAccumulator(Box<dyn Accumulator>);

impl Accumulator for JsonAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        self.0.update_batch(values)
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        self.0.merge_batch(states)
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        self.0.state()
    }

    fn size(&self) -> usize {
        size_of::<Self>() + self.0.size()
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        let list = self.0.evaluate()?;
        if list.is_null() {
            return Ok(ScalarValue::Utf8(None));
        }
        let array = list.to_array()?;
        let field = Arc::new(Field::new("json_agg", array.data_type().clone(), true));
        let options = EncoderOptions::default().with_explicit_nulls(true);
        let mut buf = Vec::new();
        make_encoder(&field, array.as_ref(), &options)?.encode(0, &mut buf);
        let json = String::from_utf8(buf).map_err(|e| DataFusionError::External(Box::new(e)))?;
        Ok(ScalarValue::Utf8(Some(json)))
    }
}
