use crate::{
    basic,
    lane::{limits, query},
    wire,
};
use dope::queue;
use dope_fiber::ask;

pub(super) struct Call<M>(pub(super) u16, pub(super) M);

pub(super) fn fields(bytes: &[u8]) -> Result<&[u8], crate::Error> {
    match bytes {
        [_, _, _, _, _, _, _, _, _, _, _, fields @ .., 0xce] => Ok(fields),
        _ => Err(crate::Error::Broken("missing method")),
    }
}

impl<M: wire::Method> ask::Shape<query::Amqp> for Call<M> {
    type Up = ask::Noted;
    type View<'l> = M::Reply;
    type Owned = M::Reply;
    type Error = crate::Error;

    fn view(
        reply: Result<Option<limits::Limits>, crate::Error>,
        bytes: &[u8],
    ) -> Result<M::Reply, crate::Error> {
        use crate::wire::Reply;
        reply?;
        M::Reply::read(if bytes.is_empty() {
            bytes
        } else {
            fields(bytes)?
        })
    }

    fn to_owned(reply: M::Reply) -> Result<M::Reply, crate::Error> {
        Ok(reply)
    }

    fn is_kept(&self) -> bool {
        self.1.keeps().is_some()
    }

    fn open(&self, why: Option<crate::Fault>) -> crate::Error {
        let name = self.1.keeps().unwrap_or_default();
        crate::Error::Unknown { name, why }
    }
}

impl<M: wire::Frame> ask::Note<crate::Error> for Call<M> {
    fn note(&self, _: usize, space: &mut queue::Space<'_>) -> Result<Option<usize>, crate::Error> {
        use crate::wire::Head;
        let mut out = space.lend().window();
        Head::write(self.0, &self.1, &mut out)?;
        out.keep();
        Ok(None)
    }
}

impl ask::Shape<query::Amqp> for Call<basic::Get<'_>> {
    type Up = ask::Noted;
    type View<'l> = Option<&'l [u8]>;
    type Owned = Option<Vec<u8>>;
    type Error = crate::Error;

    fn view(
        reply: Result<Option<limits::Limits>, crate::Error>,
        bytes: &[u8],
    ) -> Result<Option<&[u8]>, crate::Error> {
        reply?;
        Ok((!bytes.is_empty()).then_some(bytes))
    }

    fn to_owned(v: Option<&[u8]>) -> Result<Self::Owned, crate::Error> {
        Ok(v.map(<[u8]>::to_vec))
    }

    fn is_kept(&self) -> bool {
        self.1.no_ack
    }

    fn open(&self, why: Option<crate::Fault>) -> crate::Error {
        use crate::lane::query::Query;
        let name = Query::GET;
        crate::Error::Unknown { name, why }
    }
}
