use crate::error::{CellRevError, Result};
use std::cmp::Ordering;
use std::collections::BTreeSet;
use std::fmt::{Display, Formatter};

#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd, Hash)]
pub enum DataType {
    Int64,
    Utf8,
    Bool,
}

impl DataType {
    pub fn tag(self) -> u8 {
        match self {
            DataType::Int64 => 1,
            DataType::Utf8 => 2,
            DataType::Bool => 3,
        }
    }

    pub fn from_tag(tag: u8) -> Result<Self> {
        match tag {
            1 => Ok(DataType::Int64),
            2 => Ok(DataType::Utf8),
            3 => Ok(DataType::Bool),
            other => Err(CellRevError::InvalidFormat(format!(
                "unknown data type tag {other}"
            ))),
        }
    }

    pub fn name(self) -> &'static str {
        match self {
            DataType::Int64 => "int64",
            DataType::Utf8 => "utf8",
            DataType::Bool => "bool",
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Hash)]
pub enum Value {
    Null,
    Int64(i64),
    Utf8(String),
    Bool(bool),
}

impl Value {
    pub fn data_type(&self) -> Option<DataType> {
        match self {
            Value::Null => None,
            Value::Int64(_) => Some(DataType::Int64),
            Value::Utf8(_) => Some(DataType::Utf8),
            Value::Bool(_) => Some(DataType::Bool),
        }
    }

    pub fn is_null(&self) -> bool {
        matches!(self, Value::Null)
    }

    pub fn same_type_compare(&self, other: &Self) -> Option<Ordering> {
        match (self, other) {
            (Value::Int64(left), Value::Int64(right)) => Some(left.cmp(right)),
            (Value::Utf8(left), Value::Utf8(right)) => Some(left.cmp(right)),
            (Value::Bool(left), Value::Bool(right)) => Some(left.cmp(right)),
            _ => None,
        }
    }

    pub fn parse_for(data_type: DataType, text: &str) -> Result<Self> {
        if text.eq_ignore_ascii_case("null") {
            return Ok(Value::Null);
        }
        match data_type {
            DataType::Int64 => text
                .parse::<i64>()
                .map(Value::Int64)
                .map_err(|_| CellRevError::Schema(format!("{text:?} is not int64"))),
            DataType::Utf8 => Ok(Value::Utf8(text.to_owned())),
            DataType::Bool => text
                .parse::<bool>()
                .map(Value::Bool)
                .map_err(|_| CellRevError::Schema(format!("{text:?} is not bool"))),
        }
    }

    pub fn to_json(&self) -> String {
        match self {
            Value::Null => "null".to_owned(),
            Value::Int64(value) => value.to_string(),
            Value::Bool(value) => value.to_string(),
            Value::Utf8(value) => format!("\"{}\"", escape_json(value)),
        }
    }
}

impl Display for Value {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            Value::Null => write!(f, "null"),
            Value::Int64(value) => write!(f, "{value}"),
            Value::Utf8(value) => write!(f, "{value}"),
            Value::Bool(value) => write!(f, "{value}"),
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Column {
    pub name: String,
    pub data_type: DataType,
    pub nullable: bool,
}

impl Column {
    pub fn new(name: impl Into<String>, data_type: DataType, nullable: bool) -> Self {
        Self {
            name: name.into(),
            data_type,
            nullable,
        }
    }

    pub fn validate(&self, value: &Value) -> Result<()> {
        if value.is_null() {
            if self.nullable {
                return Ok(());
            }
            return Err(CellRevError::Schema(format!(
                "column {} is not nullable",
                self.name
            )));
        }
        if value.data_type() != Some(self.data_type) {
            return Err(CellRevError::Schema(format!(
                "column {} expects {}, got {}",
                self.name,
                self.data_type.name(),
                value.data_type().map(DataType::name).unwrap_or("null")
            )));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Schema {
    columns: Vec<Column>,
}

impl Schema {
    pub fn new(columns: Vec<Column>) -> Result<Self> {
        if columns.is_empty() {
            return Err(CellRevError::Schema(
                "schema must contain at least one column".into(),
            ));
        }
        let mut names = BTreeSet::new();
        for column in &columns {
            if column.name.is_empty() {
                return Err(CellRevError::Schema("column name cannot be empty".into()));
            }
            if !names.insert(column.name.clone()) {
                return Err(CellRevError::Schema(format!(
                    "duplicate column name {}",
                    column.name
                )));
            }
        }
        Ok(Self { columns })
    }

    pub fn columns(&self) -> &[Column] {
        &self.columns
    }

    pub fn len(&self) -> usize {
        self.columns.len()
    }

    pub fn is_empty(&self) -> bool {
        self.columns.is_empty()
    }

    pub fn index_of(&self, name: &str) -> Option<usize> {
        self.columns.iter().position(|column| column.name == name)
    }

    pub fn column(&self, index: usize) -> Result<&Column> {
        self.columns
            .get(index)
            .ok_or_else(|| CellRevError::Schema(format!("column index {index} is out of range")))
    }

    pub fn validate_values(&self, values: &[Value]) -> Result<()> {
        if values.len() != self.columns.len() {
            return Err(CellRevError::Row(format!(
                "row has {} cells but schema has {} columns",
                values.len(),
                self.columns.len()
            )));
        }
        for (column, value) in self.columns.iter().zip(values) {
            column.validate(value)?;
        }
        Ok(())
    }

    pub fn fingerprint(&self) -> u64 {
        let mut bytes = Vec::new();
        for column in &self.columns {
            bytes.extend_from_slice(&(column.name.len() as u32).to_le_bytes());
            bytes.extend_from_slice(column.name.as_bytes());
            bytes.push(column.data_type.tag());
            bytes.push(u8::from(column.nullable));
        }
        crate::segment::codec::checksum(&bytes)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Row {
    pub row_id: u64,
    pub values: Vec<Value>,
}

impl Row {
    pub fn new(row_id: u64, values: Vec<Value>) -> Self {
        Self { row_id, values }
    }

    pub fn to_json(&self, schema: &Schema) -> String {
        let mut fields = vec![format!("\"row_id\":{}", self.row_id)];
        for (column, value) in schema.columns().iter().zip(&self.values) {
            fields.push(format!(
                "\"{}\":{}",
                escape_json(&column.name),
                value.to_json()
            ));
        }
        format!("{{{}}}", fields.join(","))
    }
}

pub fn escape_json(text: &str) -> String {
    let mut output = String::with_capacity(text.len());
    for ch in text.chars() {
        match ch {
            '"' => output.push_str("\\\""),
            '\\' => output.push_str("\\\\"),
            '\n' => output.push_str("\\n"),
            '\r' => output.push_str("\\r"),
            '\t' => output.push_str("\\t"),
            ch if ch.is_control() => output.push_str(&format!("\\u{:04x}", ch as u32)),
            ch => output.push(ch),
        }
    }
    output
}
