use crate::lane::query;
use dope::timer;
use dope_fiber::ask::{self, part};
use std::{pin, task};

pub struct Next<'c, Q> {
    pub(super) ask: ask::Asked<Q>,
    pub(super) conn: &'c crate::Connection,
    pub(super) number: query::Number,
}

impl<Q: part::Try> Next<'_, Q> {
    pub fn timeout(self, d: impl Into<timer::Span>) -> Self {
        Self {
            ask: self.ask.timeout(d),
            ..self
        }
    }
}

impl<'c, Q> dope_fiber::Await for Next<'c, Q>
where
    Q: for<'l> part::Try<Good<'l> = Option<&'l [u8]>, Bad = crate::Error> + Unpin,
{
    type Output<'l> = Result<Option<crate::Delivery<'l, 'c>>, crate::Error>;

    fn look<'l>(
        self: pin::Pin<&mut Self>,
        turn: &mut dope_fiber::Turn<'_>,
        loan: dope_fiber::Loan<'l>,
    ) -> task::Poll<Self::Output<'l>> {
        use crate::{Acker, wire::landed};
        use std::{num::NonZeroU64, task::ready};
        let this = self.get_mut();
        let Some(bytes) = ready!(pin::Pin::new(&mut this.ask).look(turn, loan))? else {
            return task::Poll::Ready(Ok(None));
        };
        let parts = landed(bytes).ok_or(crate::Error::Broken("short delivery"))?;
        let d = crate::Delivery::parse(bytes, parts)?;
        let tag =
            NonZeroU64::new(d.delivery_tag).ok_or(crate::Error::Broken("zero delivery tag"))?;
        if d.message_count.is_none() {
            this.conn.limits.batch.credit(this.number);
        }
        task::Poll::Ready(Ok(Some(crate::Delivery {
            acker: Acker {
                conn: this.conn,
                number: this.number,
                tag,
            },
            exchange: d.exchange,
            routing_key: d.routing_key,
            redelivered: d.redelivered,
            body: d.body,
            message_count: d.message_count,
            header: d.header,
        })))
    }
}
