use crate::{Field as _, field};
use o3::data::bytes::write::{self, Scribe as _};
use std::iter;

const LIMIT: usize = 16;
const DEEP: crate::Error = crate::Error::Broken("table or array nested beyond 16 levels");

/// a value in a table
#[derive(Clone, Copy, Debug, PartialEq)]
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
    Decimal {
        scale: u8,
        value: i32,
    },
    Text(&'a [u8]),
    Array(Array<'a>),
    /// seconds since 1970
    Timestamp(u64),
    Table(Table<'a>),
    Void,
    Bytes(&'a [u8]),
}

#[derive(Clone, Copy, Debug)]
struct Raw<'a> {
    bytes: &'a [u8],
    height: usize,
}

impl<'a> Raw<'a> {
    fn check(bytes: &'a [u8]) -> Result<Self, crate::Error> {
        let mut ends = [(0, true); LIMIT];
        let mut level = 0;
        let mut height = 1;
        let mut input = bytes;
        loop {
            let (end, named) = ends[level];
            if input.len() == end {
                if level == 0 {
                    return Ok(Self { bytes, height });
                }
                level -= 1;
                continue;
            }
            if named {
                use crate::field::take;
                let len = u8::read(&mut input)?;
                take(&mut input, len as usize)?;
            }
            let tag = u8::read(&mut input)?;
            let size = match tag {
                b'V' => 0,
                b't' | b'b' | b'B' => 1,
                b's' | b'U' | b'u' => 2,
                b'I' | b'i' | b'f' => 4,
                b'D' => 5,
                b'l' | b'L' | b'd' | b'T' => 8,
                b'S' | b'x' | b'A' | b'F' => u32::read(&mut input)? as usize,
                _ => return Err(crate::Error::Broken("unknown field type")),
            };
            if end + size > input.len() {
                return Err(crate::Error::Broken("field exceeds its container"));
            }
            if matches!(tag, b'A' | b'F') {
                level += 1;
                *ends.get_mut(level).ok_or(DEEP)? = (input.len() - size, tag == b'F');
                height = height.max(level + 1);
            } else {
                input = &input[size..];
            }
        }
    }

    fn take(&mut self, n: usize) -> &'a [u8] {
        let (head, rest) = self.bytes.split_at(n);
        self.bytes = rest;
        head
    }

    fn word<const N: usize>(&mut self) -> [u8; N] {
        self.take(N).as_chunks::<N>().0[0]
    }

    fn value(&mut self) -> Value<'a> {
        let [tag] = self.word();
        match tag {
            b't' => Value::Bool(self.word::<1>()[0] != 0),
            b'b' => Value::I8(i8::from_be_bytes(self.word())),
            b'B' => Value::U8(u8::from_be_bytes(self.word())),
            b's' | b'U' => Value::I16(i16::from_be_bytes(self.word())),
            b'u' => Value::U16(u16::from_be_bytes(self.word())),
            b'I' => Value::I32(i32::from_be_bytes(self.word())),
            b'i' => Value::U32(u32::from_be_bytes(self.word())),
            b'l' => Value::I64(i64::from_be_bytes(self.word())),
            b'L' => Value::U64(u64::from_be_bytes(self.word())),
            b'f' => Value::F32(f32::from_be_bytes(self.word())),
            b'd' => Value::F64(f64::from_be_bytes(self.word())),
            b'D' => Value::Decimal {
                scale: u8::from_be_bytes(self.word()),
                value: i32::from_be_bytes(self.word()),
            },
            b'T' => Value::Timestamp(u64::from_be_bytes(self.word())),
            b'V' => Value::Void,
            _ => {
                let n = u32::from_be_bytes(self.word());
                let bytes = self.take(n as usize);
                match tag {
                    b'S' => Value::Text(bytes),
                    b'x' => Value::Bytes(bytes),
                    _ => {
                        let raw = Raw {
                            bytes,
                            height: self.height - 1,
                        };
                        if tag == b'F' {
                            Value::Table(Table(Source::Wire(raw)))
                        } else {
                            Value::Array(Array(Source::Wire(raw)))
                        }
                    }
                }
            }
        }
    }
}

#[derive(Clone, Copy, Debug)]
enum Source<'a, T> {
    Items(&'a [T]),
    Wire(Raw<'a>),
}

/// headers or arguments: a slice of pairs, or bytes from the broker
#[derive(Clone, Copy, Debug)]
pub struct Table<'a>(Source<'a, (&'a str, Value<'a>)>);

/// a slice of values, or bytes from the broker
#[derive(Clone, Copy, Debug)]
pub struct Array<'a>(Source<'a, Value<'a>>);

impl<'a> From<&'a [(&'a str, Value<'a>)]> for Table<'a> {
    fn from(items: &'a [(&'a str, Value<'a>)]) -> Self {
        Self(Source::Items(items))
    }
}

impl<'a> From<&'a [Value<'a>]> for Array<'a> {
    fn from(items: &'a [Value<'a>]) -> Self {
        Self(Source::Items(items))
    }
}

impl Default for Table<'_> {
    fn default() -> Self {
        Self(Source::Items(&[]))
    }
}

impl PartialEq for Table<'_> {
    fn eq(&self, other: &Self) -> bool {
        self.iter().eq(other.iter())
    }
}

impl PartialEq for Array<'_> {
    fn eq(&self, other: &Self) -> bool {
        self.iter().eq(other.iter())
    }
}

impl<'a> Table<'a> {
    pub fn iter(&self) -> impl Iterator<Item = (&'a [u8], Value<'a>)> + use<'a> {
        let mut source = self.0;
        iter::from_fn(move || match &mut source {
            Source::Items(items) => {
                let &(key, value) = items.split_off_first()?;
                Some((key.as_bytes(), value))
            }
            Source::Wire(raw) => {
                let &len = raw.bytes.split_off_first()?;
                Some((raw.take(len as usize), raw.value()))
            }
        })
    }

    pub fn get(&self, name: &str) -> Option<Value<'a>> {
        self.iter()
            .find_map(|(key, value)| (key == name.as_bytes()).then_some(value))
    }

    /// a table with its length in front
    pub fn read(mut input: &'a [u8]) -> Result<Self, crate::Error> {
        use crate::field::end;
        let table = crate::Field::read(&mut input)?;
        end(input)?;
        Ok(table)
    }

    pub fn write(&self, out: &mut write::Window<'_>) -> Result<(), crate::Error> {
        self.0.write(out, 0)
    }
}

impl<'a> Array<'a> {
    pub fn iter(&self) -> impl Iterator<Item = Value<'a>> + use<'a> {
        let mut source = self.0;
        iter::from_fn(move || match &mut source {
            Source::Items(items) => items.split_off_first().copied(),
            Source::Wire(raw) => (!raw.bytes.is_empty()).then(|| raw.value()),
        })
    }
}

impl<'a> crate::Field<'a> for Table<'a> {
    fn read(input: &mut &'a [u8]) -> Result<Self, crate::Error> {
        Ok(Self(Source::Wire(Raw::check(<&[u8]>::read(input)?)?)))
    }

    fn put(&self, out: &mut write::Window<'_>) -> Result<(), crate::Error> {
        self.0.write(out, 0)
    }
}

impl<T: Entry> Source<'_, T> {
    fn write(self, out: &mut write::Window<'_>, level: usize) -> Result<(), crate::Error> {
        match self {
            Self::Wire(raw) => {
                raw.fit(T::NAMED, level)?;
                raw.bytes.put(out)
            }
            Self::Items(items) => {
                if level == LIMIT {
                    return Err(DEEP);
                }
                let size = out.hold()?;
                let from = out.count();
                for &item in items {
                    item.write(out, level + 1)?;
                }
                *size = field::size(out.count() - from)?;
                Ok(())
            }
        }
    }
}

impl Raw<'_> {
    fn fit(mut self, named: bool, level: usize) -> Result<(), crate::Error> {
        if level + self.height > LIMIT {
            if level == LIMIT {
                return Err(DEEP);
            }
            while !self.bytes.is_empty() {
                if named {
                    let [len] = self.word();
                    self.take(len as usize);
                }
                match self.value() {
                    Value::Table(Table(Source::Wire(child))) => child.fit(true, level + 1)?,
                    Value::Array(Array(Source::Wire(child))) => child.fit(false, level + 1)?,
                    _ => {}
                }
            }
        }
        Ok(())
    }
}

trait Entry: Copy {
    const NAMED: bool;
    fn write(self, out: &mut write::Window<'_>, level: usize) -> Result<(), crate::Error>;
}

impl Entry for (&str, Value<'_>) {
    const NAMED: bool = true;

    fn write(self, out: &mut write::Window<'_>, level: usize) -> Result<(), crate::Error> {
        self.0.put(out)?;
        self.1.write(out, level)
    }
}

impl Entry for Value<'_> {
    const NAMED: bool = false;

    fn write(self, out: &mut write::Window<'_>, level: usize) -> Result<(), crate::Error> {
        match self {
            Self::Bool(v) => out.put([b't', v as u8])?,
            Self::I8(v) => out.put([b'b', v as u8])?,
            Self::U8(v) => out.put([b'B', v])?,
            Self::I16(v) => out.put((b"s", v.to_be_bytes()))?,
            Self::U16(v) => out.put((b"u", v.to_be_bytes()))?,
            Self::I32(v) => out.put((b"I", v.to_be_bytes()))?,
            Self::U32(v) => out.put((b"i", v.to_be_bytes()))?,
            Self::I64(v) => out.put((b"l", v.to_be_bytes()))?,
            Self::U64(v) => out.put((b"L", v.to_be_bytes()))?,
            Self::F32(v) => out.put((b"f", v.to_be_bytes()))?,
            Self::F64(v) => out.put((b"d", v.to_be_bytes()))?,
            Self::Decimal { scale, value } => out.put(([b'D', scale], value.to_be_bytes()))?,
            Self::Timestamp(v) => out.put((b"T", v.to_be_bytes()))?,
            Self::Text(bytes) => out.put((b"S", (field::size(bytes.len())?, bytes)))?,
            Self::Bytes(bytes) => out.put((b"x", (field::size(bytes.len())?, bytes)))?,
            Self::Void => out.put(b"V")?,
            Self::Table(table) => {
                out.put(b"F")?;
                table.0.write(out, level)?;
            }
            Self::Array(array) => {
                out.put(b"A")?;
                array.0.write(out, level)?;
            }
        }
        Ok(())
    }
}
