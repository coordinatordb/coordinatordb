/*! Store an exact numeric pair in two words, keeping the declared types for state I/O. */

use coordinator_columns::{Column, ColumnView};
use coordinator_expr::{AggregateAccumulator, FnContext};
use coordinator_types::{DataType, Result, Value};
use hashbrown::HashSet;

use super::super::state::{corrupt, in_state, read_var_uint, write_var_uint};

#[derive(Clone, Copy)]
enum Field {
    Unsigned,
    Signed,
    Float,
}

impl Field {
    fn new(ty: &DataType) -> Option<Self> {
        match ty {
            DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Date
            | DataType::DateTime(_) => Some(Self::Unsigned),
            DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64 => {
                Some(Self::Signed)
            }
            DataType::Float32 | DataType::Float64 => Some(Self::Float),
            _ => None,
        }
    }

    fn bits(self, value: &Value) -> Option<u64> {
        match self {
            Self::Unsigned => value.as_u64(),
            Self::Signed => value.as_i64().map(|n| n as u64),
            Self::Float => value.as_f64().map(f64::to_bits),
        }
    }

    fn at(self, column: &Column, row: usize) -> Option<u64> {
        if column.is_null(row) {
            return None;
        }
        match self {
            Self::Unsigned => column.as_u64(row),
            Self::Signed => column.as_i64(row).map(|n| n as u64),
            Self::Float => column.as_f64(row).map(f64::to_bits),
        }
    }

    fn value(self, bits: u64) -> Value {
        match self {
            Self::Unsigned => Value::UInt64(bits),
            Self::Signed => Value::Int64(bits as i64),
            Self::Float => Value::Float64(f64::from_bits(bits)),
        }
    }
}

pub(super) struct NumericPair {
    types: [DataType; 2],
    fields: [Field; 2],
    keys: HashSet<[u64; 2]>,
}

impl NumericPair {
    pub(super) fn new(types: &[DataType]) -> Option<Self> {
        let [a, b] = types else { return None };
        let fields = [Field::new(a)?, Field::new(b)?];
        // Unsigned integer pairs already use compressed bitmap words.
        if fields.iter().all(|f| matches!(f, Field::Unsigned)) {
            return None;
        }
        Some(Self {
            types: [a.clone(), b.clone()],
            fields,
            keys: HashSet::new(),
        })
    }
}

impl AggregateAccumulator for NumericPair {
    fn step(&mut self, args: &[Value], _: &mut dyn FnContext) -> Result<()> {
        if let (Some(a), Some(b)) = (self.fields[0].bits(&args[0]), self.fields[1].bits(&args[1])) {
            self.keys.insert([a, b]);
        }
        Ok(())
    }

    fn step_block(&mut self, args: &[Column], _: &mut dyn FnContext) -> Result<()> {
        if let (Some((a, sa)), Some((b, sb))) = (args[0].buffer(), args[1].buffer()) {
            let (a, b) = (a.view(), b.view());
            if a.nulls.is_none() && b.nulls.is_none() {
                match (a.values, b.values) {
                    (ColumnView::UInt64(a), ColumnView::Float64(b)) => {
                        for row in 0..args[0].len() {
                            self.keys
                                .insert([a[sa.source_row(row)], b[sb.source_row(row)].to_bits()]);
                        }
                        return Ok(());
                    }
                    (ColumnView::Float64(a), ColumnView::UInt64(b)) => {
                        for row in 0..args[0].len() {
                            self.keys
                                .insert([a[sa.source_row(row)].to_bits(), b[sb.source_row(row)]]);
                        }
                        return Ok(());
                    }
                    _ => {}
                }
            }
        }
        for i in 0..args[0].len() {
            if let (Some(a), Some(b)) = (
                self.fields[0].at(&args[0], i),
                self.fields[1].at(&args[1], i),
            ) {
                self.keys.insert([a, b]);
            }
        }
        Ok(())
    }

    fn merge_local(&mut self, other: &mut dyn AggregateAccumulator) -> bool {
        let Some(other) = (other as &mut dyn std::any::Any).downcast_mut::<Self>() else {
            return false;
        };
        if self.types != other.types {
            return false;
        }
        if self.keys.len() < other.keys.len() {
            std::mem::swap(&mut self.keys, &mut other.keys);
        }
        for key in other.keys.drain() {
            self.keys.insert(key);
        }
        true
    }

    fn finalize(&mut self, _: &mut dyn FnContext) -> Result<Value> {
        Ok(Value::UInt64(self.keys.len() as u64))
    }

    fn heap_bytes(&self) -> usize {
        self.keys.capacity() * (size_of::<[u64; 2]>() + 1)
    }

    fn write_state(&self, out: &mut Vec<u8>) -> Result<()> {
        write_var_uint(self.keys.len() as u64, out);
        for key in &self.keys {
            for (i, &bits) in key.iter().enumerate() {
                coordinator_fileformat::value_codec::write_value(
                    &self.types[i],
                    &self.fields[i].value(bits),
                    out,
                )
                .map_err(in_state)?;
            }
        }
        Ok(())
    }

    fn merge_state(&mut self, input: &mut &[u8]) -> Result<()> {
        let count = read_var_uint(input)?;
        if count > 1_000_000_000 {
            return Err(corrupt("too many values in a collection state"));
        }
        for _ in 0..count {
            let mut key = [0; 2];
            for (i, key) in key.iter_mut().enumerate() {
                let v = coordinator_fileformat::value_codec::read_value(&self.types[i], input)
                    .map_err(in_state)?;
                *key = self.fields[i].bits(&v).expect("native numeric state");
            }
            self.keys.insert(key);
        }
        Ok(())
    }
}
