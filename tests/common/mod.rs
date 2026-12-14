use dope_amqp091::failure;
use dope_amqp091::message::field::{Table, Value};
use o3::buffer::{self, storage};

pub mod check;
pub mod ledger;
pub mod rounds;
pub mod settings;
mod sink;

pub use sink::Sink;

pub struct Fields {
    pub bytes: storage::Shared,
    pub valid: bool,
}

impl Fields {
    pub fn table(reverse: bool) -> Result<Value, failure::Error> {
        let mut nested = Table::new();
        let mut entries = [("a", Value::from(1i32)), ("z", Value::from(2i32))];
        if reverse {
            entries.reverse();
        }
        for (key, value) in entries {
            nested.insert(key, value)?;
        }

        let mut table = Table::new();
        let mut entries = [
            ("a-nested", Value::table(nested)?),
            ("m-replaced", Value::string(b"obsolete".to_vec())?),
            ("z-id", Value::from(7i32)),
        ];
        if reverse {
            entries.reverse();
        }
        for (key, value) in entries {
            table.insert(key, value)?;
        }
        table.insert("m-replaced", Value::from(true))?;
        Value::table(table)
    }

    pub fn tagged(tag: u8) -> Result<Self, storage::AllocError> {
        let payload: Option<&[u8]> = match tag {
            b't' => Some(&[2]),
            b'b' => Some(&[0x80]),
            b'B' => Some(&[0xff]),
            b'U' | b's' | b'u' => Some(&[0xff, 0xfe]),
            b'I' | b'i' => Some(&[0xff, 0xff, 0xff, 0xfe]),
            b'L' | b'l' | b'T' => Some(&[0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xfe]),
            b'f' => Some(&[0x3f, 0xc0, 0, 0]),
            b'd' => Some(&[0x3f, 0xf8, 0, 0, 0, 0, 0, 0]),
            b'D' => Some(&[2, 0xff, 0xff, 0xff, 0xfe]),
            b'S' | b'x' => Some(&[0, 0, 0, 2, 0xff, 0]),
            b'A' => Some(&[0, 0, 0, 3, b't', 2, b'V']),
            b'F' => Some(&[0, 0, 0, 4, 1, b'n', b't', 2]),
            b'V' => Some(&[]),
            _ => None,
        };
        let data = payload.unwrap_or_default();
        let mut key = [0, 0, 0, 0, 1, b'k', tag];
        key[..4].copy_from_slice(&(6 + data.len() as u32).to_be_bytes());
        Ok(Self {
            bytes: Self::content(0, 1 << 13, [&key, data, &[1, b'z', b'V']])?,
            valid: payload.is_some(),
        })
    }

    pub fn content(
        size: u64,
        flags: u16,
        [head, body, tail]: [&[u8]; 3],
    ) -> Result<storage::Shared, storage::AllocError> {
        let size = size.to_be_bytes();
        let flags = flags.to_be_bytes();
        let parts = [&[0, 60, 0, 0][..], &size, &flags, head, body, tail];
        let Some(bytes) =
            buffer::raw::Slices::try_new(parts).map_err(storage::AllocError::Capacity)?
        else {
            unreachable!("header")
        };
        Ok(bytes.try_owned()?.into_shared())
    }

    pub fn header(flags: u16, bytes: &[u8]) -> Result<storage::Shared, storage::AllocError> {
        Self::content(0, flags, [bytes, &[], &[]])
    }
}

pub const NESTED_INVALID_TAG: &[u8] = &[
    0, 0, 0, 15, 1, b'n', b'F', 0, 0, 0, 8, 1, b'a', b'A', 0, 0, 0, 1, b'?',
];
