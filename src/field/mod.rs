use o3::data::bytes::write::{self, Scribe as _};

pub(crate) mod props;
pub(crate) mod table;
pub(crate) mod text;

pub(crate) trait Field<'a>: Sized {
    fn read(input: &mut &'a [u8]) -> Result<Self, crate::Error>;
    fn put(&self, out: &mut write::Window<'_>) -> Result<(), crate::Error>;
}

pub(crate) fn take<'a>(input: &mut &'a [u8], n: usize) -> Result<&'a [u8], crate::Error> {
    input
        .split_off(..n)
        .ok_or(crate::Error::Broken("truncated field"))
}

pub(crate) fn end(input: &[u8]) -> Result<(), crate::Error> {
    if input.is_empty() {
        Ok(())
    } else {
        Err(crate::Error::Broken("trailing fields"))
    }
}

pub(crate) fn size(need: usize) -> Result<[u8; 4], crate::Error> {
    u32::try_from(need)
        .map(u32::to_be_bytes)
        .map_err(|_wide| crate::Error::Long {
            need,
            most: u32::MAX as usize,
        })
}

fn word<const N: usize>(input: &mut &[u8]) -> Result<[u8; N], crate::Error> {
    let (bytes, rest) = input
        .split_first_chunk()
        .ok_or(crate::Error::Broken("truncated number"))?;
    *input = rest;
    Ok(*bytes)
}

impl Field<'_> for u8 {
    fn read(input: &mut &[u8]) -> Result<Self, crate::Error> {
        Ok(Self::from_be_bytes(word(input)?))
    }

    fn put(&self, out: &mut write::Window<'_>) -> Result<(), crate::Error> {
        Ok(out.put(self.to_be_bytes())?)
    }
}

impl Field<'_> for u16 {
    fn read(input: &mut &[u8]) -> Result<Self, crate::Error> {
        Ok(Self::from_be_bytes(word(input)?))
    }

    fn put(&self, out: &mut write::Window<'_>) -> Result<(), crate::Error> {
        Ok(out.put(self.to_be_bytes())?)
    }
}

impl Field<'_> for u32 {
    fn read(input: &mut &[u8]) -> Result<Self, crate::Error> {
        Ok(Self::from_be_bytes(word(input)?))
    }

    fn put(&self, out: &mut write::Window<'_>) -> Result<(), crate::Error> {
        Ok(out.put(self.to_be_bytes())?)
    }
}

impl Field<'_> for u64 {
    fn read(input: &mut &[u8]) -> Result<Self, crate::Error> {
        Ok(Self::from_be_bytes(word(input)?))
    }

    fn put(&self, out: &mut write::Window<'_>) -> Result<(), crate::Error> {
        Ok(out.put(self.to_be_bytes())?)
    }
}

impl<'a> Field<'a> for &'a [u8] {
    fn read(input: &mut &'a [u8]) -> Result<Self, crate::Error> {
        let n = u32::read(input)?;
        take(input, n as usize)
    }

    fn put(&self, out: &mut write::Window<'_>) -> Result<(), crate::Error> {
        Ok(out.put((size(self.len())?, *self))?)
    }
}

impl<'a> Field<'a> for &'a str {
    fn read(input: &mut &'a [u8]) -> Result<Self, crate::Error> {
        crate::Text::read(input)?
            .to_str()
            .map_err(crate::Error::Utf8)
    }

    fn put(&self, out: &mut write::Window<'_>) -> Result<(), crate::Error> {
        crate::Text::from(*self).put(out)
    }
}

impl Field<'_> for String {
    fn read(input: &mut &[u8]) -> Result<Self, crate::Error> {
        Ok(<&str>::read(input)?.to_owned())
    }

    fn put(&self, out: &mut write::Window<'_>) -> Result<(), crate::Error> {
        self.as_str().put(out)
    }
}
