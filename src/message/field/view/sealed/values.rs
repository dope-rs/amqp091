use std::slice;

use o3::buffer::{self, storage::text::nested};

use crate::message::field::{self, tag};
use crate::message::property;
use crate::protocol::wire::text::short;

#[derive(Clone, Copy, PartialEq, Eq)]
pub struct TableSpan;

impl nested::Grammar for TableSpan {
    const SHAPES: &'static [nested::Shape; 256] = &{
        let mut tags = [nested::Shape::Invalid; 256];
        tags[tag::BOOL as usize] = nested::Shape::One;
        tags[tag::I8 as usize] = nested::Shape::One;
        tags[tag::U8 as usize] = nested::Shape::One;
        tags[tag::I16 as usize] = nested::Shape::Two;
        tags[tag::I16_ALIAS as usize] = nested::Shape::Two;
        tags[tag::U16 as usize] = nested::Shape::Two;
        tags[tag::I32 as usize] = nested::Shape::Four;
        tags[tag::U32 as usize] = nested::Shape::Four;
        tags[tag::F32 as usize] = nested::Shape::Four;
        tags[tag::I64 as usize] = nested::Shape::Eight;
        tags[tag::U64 as usize] = nested::Shape::Eight;
        tags[tag::F64 as usize] = nested::Shape::Eight;
        tags[tag::TIMESTAMP as usize] = nested::Shape::Eight;
        tags[tag::DECIMAL as usize] = nested::Shape::Split;
        tags[tag::STRING as usize] = nested::Shape::Bytes;
        tags[tag::BYTES as usize] = nested::Shape::Bytes;
        tags[tag::ARRAY as usize] = nested::Shape::Array;
        tags[tag::TABLE as usize] = nested::Shape::Table;
        tags[tag::VOID as usize] = nested::Shape::Empty;
        tags
    };
}

#[derive(Clone, Copy)]
pub struct Table<'a> {
    source: Source<&'a field::Table, nested::Cursor<'a, TableSpan, true>>,
}

#[derive(Clone, Copy)]
enum Source<O, W> {
    Owned(O),
    Wire(W),
}

impl<S: buffer::raw::Source> property::Properties<S, TableSpan> {
    pub fn headers(&self) -> Option<Table<'_>> {
        self.text.0.table().map(Table::wire)
    }
}

impl<'a> Table<'a> {
    pub(crate) const fn owned(table: &'a field::Table) -> Self {
        Self {
            source: Source::Owned(table),
        }
    }

    const fn wire(body: nested::Cursor<'a, TableSpan, true>) -> Self {
        Self {
            source: Source::Wire(body),
        }
    }

    pub fn iter(self) -> TableIter<'a> {
        let source = match self.source {
            Source::Owned(table) => Source::Owned(table.entries()),
            Source::Wire(body) => Source::Wire(body),
        };
        TableIter { source }
    }

    pub fn is_empty(self) -> bool {
        match self.source {
            Source::Owned(table) => table.entries().len() == 0,
            Source::Wire(body) => body.is_empty(),
        }
    }
}

pub struct TableIter<'a> {
    source:
        Source<slice::Iter<'a, (short::Buf, field::Value)>, nested::Cursor<'a, TableSpan, true>>,
}

impl<'a> Iterator for TableIter<'a> {
    type Item = (&'a str, Value<'a>);

    fn next(&mut self) -> Option<Self::Item> {
        match &mut self.source {
            Source::Owned(entries) => entries
                .next()
                .map(|(key, value)| (key.as_ref(), value.view())),
            Source::Wire(input) => {
                let (key, value) = input.next()?;
                Some((key, decode(value)))
            }
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        match &self.source {
            Source::Owned(entries) => entries.size_hint(),
            Source::Wire(_) => (0, None),
        }
    }
}

#[derive(Clone, Copy)]
pub struct Array<'a> {
    source: Source<&'a [field::Value], nested::Cursor<'a, TableSpan, false>>,
}

impl<'a> Array<'a> {
    pub(in crate::message::field) const fn owned(values: &'a [field::Value]) -> Self {
        Self {
            source: Source::Owned(values),
        }
    }

    const fn wire(body: nested::Cursor<'a, TableSpan, false>) -> Self {
        Self {
            source: Source::Wire(body),
        }
    }

    pub fn iter(self) -> ArrayIter<'a> {
        let source = match self.source {
            Source::Owned(values) => Source::Owned(values.iter()),
            Source::Wire(body) => Source::Wire(body),
        };
        ArrayIter { source }
    }

    pub fn is_empty(self) -> bool {
        match self.source {
            Source::Owned(values) => values.is_empty(),
            Source::Wire(body) => body.is_empty(),
        }
    }
}

pub struct ArrayIter<'a> {
    source: Source<slice::Iter<'a, field::Value>, nested::Cursor<'a, TableSpan, false>>,
}

impl<'a> Iterator for ArrayIter<'a> {
    type Item = Value<'a>;

    fn next(&mut self) -> Option<Self::Item> {
        match &mut self.source {
            Source::Owned(values) => values.next().map(field::Value::view),
            Source::Wire(input) => input.next().map(decode),
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        match &self.source {
            Source::Owned(values) => values.size_hint(),
            Source::Wire(_) => (0, None),
        }
    }
}

#[derive(Clone, Copy)]
pub enum Value<'a> {
    Bool(bool),
    I8(i8),
    U8(u8),
    I16(i16),
    U16(u16),
    I32(i32),
    U32(u32),
    I64(i64),
    U64(u64),
    F32(f32),
    F64(f64),
    Decimal { scale: u8, value: i32 },
    String(&'a [u8]),
    Array(Array<'a>),
    Timestamp(u64),
    Table(Table<'a>),
    Void,
    Bytes(&'a [u8]),
}

fn decode(value: nested::Value<'_, TableSpan>) -> Value<'_> {
    match value {
        nested::Value::One(tag::BOOL, n) => Value::Bool(n != 0),
        nested::Value::One(tag::I8, n) => Value::I8(n as i8),
        nested::Value::One(tag::U8, n) => Value::U8(n),
        nested::Value::Two(tag::I16 | tag::I16_ALIAS, n) => Value::I16(i16::from_be_bytes(n)),
        nested::Value::Two(tag::U16, n) => Value::U16(u16::from_be_bytes(n)),
        nested::Value::Four(tag::I32, n) => Value::I32(i32::from_be_bytes(n)),
        nested::Value::Four(tag::U32, n) => Value::U32(u32::from_be_bytes(n)),
        nested::Value::Eight(tag::U64, n) => Value::U64(u64::from_be_bytes(n)),
        nested::Value::Eight(tag::I64, n) => Value::I64(i64::from_be_bytes(n)),
        nested::Value::Four(tag::F32, n) => Value::F32(f32::from_be_bytes(n)),
        nested::Value::Eight(tag::F64, n) => Value::F64(f64::from_be_bytes(n)),
        nested::Value::Split(tag::DECIMAL, scale, n) => Value::Decimal {
            scale,
            value: i32::from_be_bytes(n),
        },
        nested::Value::Bytes(tag::STRING, bytes) => Value::String(bytes),
        nested::Value::Array(tag::ARRAY, child) => Value::Array(Array::wire(child)),
        nested::Value::Eight(tag::TIMESTAMP, n) => Value::Timestamp(u64::from_be_bytes(n)),
        nested::Value::Table(tag::TABLE, child) => Value::Table(Table::wire(child)),
        nested::Value::Empty(tag::VOID) => Value::Void,
        nested::Value::Bytes(tag::BYTES, bytes) => Value::Bytes(bytes),
        _ => unreachable!("tag"),
    }
}
