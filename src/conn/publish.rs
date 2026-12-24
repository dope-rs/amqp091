use crate::lane::{limits, query};
use dope::queue;
use dope_fiber::ask;

/// a message to send; the empty exchange routes to the queue named by `routing_key`
#[derive(Clone, Copy, Default)]
pub struct Publish<'a> {
    pub exchange: &'a str,
    pub routing_key: &'a str,
    /// fails with `Error::Returned` if no queue takes it; needs `confirm::Select`
    pub mandatory: bool,
    pub properties: crate::Properties<'a>,
    pub body: &'a [u8],
}

pub(super) struct Post<'a>(pub(super) u16, pub(super) Publish<'a>, pub(super) usize);

impl ask::Shape<query::Amqp> for Post<'_> {
    type Up = ask::Noted;
    type View<'l> = ();
    type Owned = ();
    type Error = crate::Error;

    fn view(
        reply: Result<Option<limits::Limits>, crate::Error>,
        _: &[u8],
    ) -> Result<(), crate::Error> {
        reply?;
        Ok(())
    }

    fn to_owned((): ()) -> Result<(), crate::Error> {
        Ok(())
    }

    fn open(&self, why: Option<crate::Fault>) -> crate::Error {
        use crate::lane::query::Query;
        let name = Query::PUBLISH;
        crate::Error::Unknown { name, why }
    }
}

impl ask::Note<crate::Error> for Post<'_> {
    fn note(
        &self,
        from: usize,
        space: &mut queue::Space<'_>,
    ) -> Result<Option<usize>, crate::Error> {
        let Self(at, m, most) = self;
        let mut out = space.lend().window();
        let mut done = if from == 0 {
            use crate::{
                basic::Publish,
                wire::{Head, header},
            };
            let publish = Publish {
                exchange: m.exchange,
                routing_key: m.routing_key,
                mandatory: m.mandatory,
                immediate: false,
            };
            Head::write(*at, publish, &mut out)?;
            header(*at, &m.properties, m.body.len(), *most, &mut out)?;
            0
        } else {
            from - 1
        };
        while done < m.body.len() {
            let size = out.spare().min(*most);
            if size <= 8 {
                break;
            }
            use crate::wire::part;
            let end = m.body.len().min(done + size - 8);
            part(*at, &m.body[done..end], &mut out)?;
            done = end;
        }
        out.keep();
        Ok((done < m.body.len()).then_some(done + 1))
    }
}
