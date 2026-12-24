use crate::{invalid, lane::query};
use dope_fiber::{ask, resource};
use o3::proof::width;
use std::num;

const PLAIN: num::NonZeroU16 = <num::NonZeroU16 as width::Given<5672>>::GIVEN;
const SECURE: num::NonZeroU16 = <num::NonZeroU16 as width::Given<5671>>::GIVEN;

/// opens connections to the broker of a `Config`
#[derive(Clone, Copy)]
pub struct Broker(ask::Handle<query::Amqp>);

impl resource::Remote for Broker {
    type Config = crate::Config;
    type Error = invalid::Config;
    type Pool = query::Amqp;
    type Link<'d, H, I> = crate::Lane<'d, H, I>;

    fn most(c: &crate::Config) -> Option<num::NonZeroU32> {
        c.max_connections
    }

    fn open(c: &crate::Config) -> Result<resource::Address<query::Amqp>, invalid::Config> {
        use crate::lane::own::Own;
        use dope_dns::Target;
        let usual = if c.tls.is_some() { SECURE } else { PLAIN };
        let port = c.address.port.unwrap_or(usual);
        let peer = Target::new(&c.address.host, port).map_err(invalid::Config::Host)?;
        Ok(resource::Address {
            peer,
            own: Own::new(c)?,
        })
    }
}

impl From<ask::Handle<query::Amqp>> for Broker {
    fn from(handle: ask::Handle<query::Amqp>) -> Self {
        Self(handle)
    }
}

impl Broker {
    /// opens a connection and logs in
    pub fn connection(
        self,
    ) -> impl dope_fiber::Op<Output = Result<crate::Connection, crate::Error>> {
        use dope_fiber::{ask::part::Safe, block};
        Safe(block! {
            use crate::{conn::channel::Login, lane::query::Query};
            let (hold, limits) = self.0.hold(Query::Login, (), Login).await?;
            Ok(crate::Connection::new(hold, limits))
        })
    }
}
