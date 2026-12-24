use o3::data::bytes::write;
use std::fmt;

/// a short string as the broker sent it, UTF-8 or not
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct Text<'a>(&'a [u8]);

impl<'a> Text<'a> {
    pub const fn as_bytes(&self) -> &'a [u8] {
        self.0
    }

    pub const fn to_str(&self) -> Result<&'a str, std::str::Utf8Error> {
        use std::str::from_utf8;
        from_utf8(self.0)
    }
}

impl PartialEq<str> for Text<'_> {
    fn eq(&self, other: &str) -> bool {
        self.0 == other.as_bytes()
    }
}

impl PartialEq<&str> for Text<'_> {
    fn eq(&self, other: &&str) -> bool {
        self == *other
    }
}

impl<'a> From<&'a str> for Text<'a> {
    fn from(text: &'a str) -> Self {
        Self(text.as_bytes())
    }
}

impl fmt::Display for Text<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        String::from_utf8_lossy(self.0).fmt(f)
    }
}

impl<'a> crate::Field<'a> for Text<'a> {
    fn read(input: &mut &'a [u8]) -> Result<Self, crate::Error> {
        use crate::field::take;
        let n = u8::read(input)?;
        Ok(Self(take(input, n as usize)?))
    }

    fn put(&self, out: &mut write::Window<'_>) -> Result<(), crate::Error> {
        use o3::data::bytes::write::Scribe as _;
        let n = u8::try_from(self.0.len()).map_err(|_wide| crate::Error::Long {
            need: self.0.len(),
            most: 255,
        })?;
        Ok(out.put(([n], self.0))?)
    }
}
