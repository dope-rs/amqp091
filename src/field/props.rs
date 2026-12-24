use o3::data::bytes::write;

#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct Properties<'a> {
    pub content: Content<'a>,
    pub headers: Option<crate::Table<'a>>,
    /// 2 keeps the message on disk
    pub delivery_mode: Option<u8>,
    pub priority: Option<u8>,
    /// lifetime in milliseconds, as decimal text
    pub expiration: Option<&'a str>,
    /// seconds since 1970
    pub timestamp: Option<u64>,
    pub link: Link<'a>,
    pub origin: Origin<'a>,
}

/// what the body is
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct Content<'a> {
    /// `content_type`, a MIME type
    pub mime: Option<&'a str>,
    /// `content_encoding`
    pub encoding: Option<&'a str>,
    /// `type`, a name chosen by the application
    pub kind: Option<&'a str>,
}

/// how a request finds its answer
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct Link<'a> {
    /// `message_id`
    pub id: Option<&'a str>,
    /// `correlation_id`
    pub request: Option<&'a str>,
    /// `reply_to`, the queue for the answer
    pub reply: Option<&'a str>,
}

/// who sent the message
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct Origin<'a> {
    /// `user_id`; the broker refuses another user than that of the connection
    pub user: Option<&'a str>,
    /// `app_id`
    pub app: Option<&'a str>,
    /// `cluster_id`
    pub cluster: Option<&'a str>,
}

struct Input<'a> {
    flags: u16,
    bytes: &'a [u8],
}

impl<'a> Input<'a> {
    fn next<T: crate::Field<'a>>(&mut self) -> Result<Option<T>, crate::Error> {
        let is_there = self.flags >> 15 != 0;
        self.flags <<= 1;
        is_there.then(|| T::read(&mut self.bytes)).transpose()
    }
}

struct Output<'o, 'b> {
    flags: u16,
    out: &'o mut write::Window<'b>,
}

impl Output<'_, '_> {
    fn put<'a, T: crate::Field<'a>>(&mut self, value: &Option<T>) -> Result<(), crate::Error> {
        self.flags = self.flags << 1 | u16::from(value.is_some());
        match value {
            Some(value) => value.put(self.out),
            None => Ok(()),
        }
    }
}

impl<'a> Properties<'a> {
    /// reads the property flags and fields of a content header
    pub fn read(mut bytes: &'a [u8]) -> Result<Self, crate::Error> {
        use crate::{Field, field::end};
        let flags = u16::read(&mut bytes)?;
        if flags & 3 != 0 {
            return Err(crate::Error::Broken("unknown property flags"));
        }
        let mut input = Input { flags, bytes };
        let mut all = Self::default();
        all.content.mime = input.next()?;
        all.content.encoding = input.next()?;
        all.headers = input.next()?;
        all.delivery_mode = input.next()?;
        all.priority = input.next()?;
        all.link.request = input.next()?;
        all.link.reply = input.next()?;
        all.expiration = input.next()?;
        all.link.id = input.next()?;
        all.timestamp = input.next()?;
        all.content.kind = input.next()?;
        all.origin.user = input.next()?;
        all.origin.app = input.next()?;
        all.origin.cluster = input.next()?;
        end(input.bytes)?;
        Ok(all)
    }

    /// writes what `read` reads
    pub fn write(&self, out: &mut write::Window<'_>) -> Result<(), crate::Error> {
        let flags = out.hold()?;
        let mut all = Output { flags: 0, out };
        all.put(&self.content.mime)?;
        all.put(&self.content.encoding)?;
        all.put(&self.headers)?;
        all.put(&self.delivery_mode)?;
        all.put(&self.priority)?;
        all.put(&self.link.request)?;
        all.put(&self.link.reply)?;
        all.put(&self.expiration)?;
        all.put(&self.link.id)?;
        all.put(&self.timestamp)?;
        all.put(&self.content.kind)?;
        all.put(&self.origin.user)?;
        all.put(&self.origin.app)?;
        all.put(&self.origin.cluster)?;
        *flags = (all.flags << 2).to_be_bytes();
        Ok(())
    }
}
