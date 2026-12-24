use crate::{
    basic,
    conn::{self, call, consumer, publish, told},
    lane::{limits, query},
    wire,
};
use dope_fiber::ask::{self, hold, part};
use std::{cell, collections};

struct Numbers {
    /// the one free longest first
    free: collections::VecDeque<u16>,
    last: u16,
    life: u32,
}

/// a connection that is logged in; an alarm at the broker stops all of one that publishes, its acks too
pub struct Connection {
    pub(super) hold: hold::Hold<query::Amqp>,
    pub(super) limits: limits::Limits,
    numbers: cell::RefCell<Numbers>,
}

impl Connection {
    pub(crate) fn new(hold: hold::Hold<query::Amqp>, limits: limits::Limits) -> Self {
        Self {
            hold,
            limits,
            numbers: cell::RefCell::new(Numbers {
                free: collections::VecDeque::new(),
                last: 0,
                life: 0,
            }),
        }
    }

    fn number(&self) -> Result<query::Number, crate::Error> {
        let mut numbers = self.numbers.borrow_mut();
        let life = numbers.life.checked_add(1);
        numbers.life = life.ok_or(crate::Error::Broken("channel lives exhausted"))?;
        let most = self.limits.channels;
        let at = if numbers.last < most {
            numbers.last += 1;
            numbers.last
        } else {
            let free = numbers.free.pop_front();
            free.ok_or(crate::Error::Channels(most))?
        };
        let life = numbers.life;
        Ok(query::Number { at, life })
    }

    pub fn channel(&self) -> impl dope_fiber::Op<Output = Result<Channel<'_>, crate::Error>> {
        part::Safe(dope_fiber::block! {
            use crate::channel::Open;
            let number = self.number()?;
            let channel = Channel {
                conn: self,
                number,
                is_over: false,
            };
            let open = told::Told(call::Call(number.at, Open {}));
            let ask = self.hold.ask(query::Query::Open(number), open);
            ask.into_owned().await?;
            Ok(channel)
        })
    }

    /// closes it, with a reason for the log of the broker; 200 is success
    pub fn close(
        self,
        code: u16,
        text: &str,
    ) -> impl dope_fiber::Op<Output = Result<(), crate::Error>> {
        part::Safe(dope_fiber::block! {
            use crate::connection::Close;
            let close = Close {
                reply_code: code,
                reply_text: text.into(),
                ..Default::default()
            };
            let ask = self.hold.ask(query::Query::Close, told::Told(call::Call(0, close)));
            ask.into_owned().await?;
            Ok(())
        })
    }
}

pub(crate) struct Login;

impl ask::Shape<query::Amqp> for Login {
    type Up = ask::Bare;
    type View<'l> = limits::Limits;
    type Owned = limits::Limits;
    type Error = crate::Error;

    fn view(
        reply: Result<Option<limits::Limits>, crate::Error>,
        _: &[u8],
    ) -> Result<limits::Limits, crate::Error> {
        reply?.ok_or(crate::Error::Broken("missing tune"))
    }

    fn to_owned(limits: limits::Limits) -> Result<limits::Limits, crate::Error> {
        Ok(limits)
    }

    fn is_kept(&self) -> bool {
        false
    }
}

/// one lane of a connection; dropped, it is closed, and what is not acknowledged goes back
pub struct Channel<'c> {
    pub(super) conn: &'c Connection,
    pub(super) number: query::Number,
    is_over: bool,
}

impl Drop for Channel<'_> {
    fn drop(&mut self) {
        let awake = &self.conn.limits.batch.awake;
        if awake.get() == Some(self.number.life) {
            awake.set(None);
        }
        if !self.is_over {
            use crate::lane::limits::Word;
            let mut queue = self.conn.limits.batch.queue.borrow_mut();
            queue.push_back(Word::Left(self.number));
            self.conn.hold.wake();
        }
        self.conn
            .numbers
            .borrow_mut()
            .free
            .push_back(self.number.at);
    }
}

impl<'c> Channel<'c> {
    /// sends any method that has a reply, such as `queue::Declare`
    pub fn call<M: wire::Method>(
        &self,
        m: M,
    ) -> impl dope_fiber::Op<Output = Result<M::Reply, crate::Error>> {
        use crate::wire::Reply;
        let ask = query::Query::Call(self.number, M::Reply::ID, m.keeps());
        let whole = call::Call(self.number.at, m);
        self.conn.hold.ask(ask, whole).into_owned()
    }

    pub fn close(self) -> impl dope_fiber::Op<Output = Result<(), crate::Error>> {
        part::Safe(dope_fiber::block! {
            use crate::conn::acker;
            let mut channel = self;
            let shut = query::Query::Shut(channel.number);
            channel.conn.hold.ask(shut, acker::Ack).into_owned().await?;
            channel.is_over = true;
            Ok(())
        })
    }

    /// waits for the broker after `confirm::Select`; without, only until the message is written out
    ///
    /// ```no_run
    /// use amqp091::{Channel, Error, Publish, confirm};
    ///
    /// #[dope_fiber::fiber]
    /// async fn send(channel: &Channel<'_>) -> Result<(), Error> {
    ///     channel.call(confirm::Select {}).await?;
    ///     let hello = Publish {
    ///         routing_key: "greetings",
    ///         body: b"hello",
    ///         ..Default::default()
    ///     };
    ///     channel.publish(hello).await
    /// }
    /// ```
    pub fn publish(
        &self,
        m: publish::Publish<'_>,
    ) -> impl dope_fiber::Op<Output = Result<(), crate::Error>> {
        use crate::conn::publish::Post;
        let ask = query::Query::Publish(self.number, m.mandatory);
        let post = Post(self.number.at, m, self.conn.limits.frame);
        self.conn.hold.ask(ask, post).into_owned()
    }

    /// reads the messages of a queue as they arrive
    ///
    /// ```no_run
    /// use amqp091::{Channel, Consume, Error, Long};
    ///
    /// #[dope_fiber::fiber]
    /// async fn print(channel: Channel<'_>) -> Result<(), Error> {
    ///     let all = Consume {
    ///         queue: "greetings",
    ///         ..Default::default()
    ///     };
    ///     let mut consumer = channel.consume(all).await?;
    ///     while let Some(message) = consumer.next().await? {
    ///         match message.body {
    ///             Ok(body) => println!("{}", String::from_utf8_lossy(body)),
    ///             Err(Long(length)) => eprintln!("{length} bytes are too many"),
    ///         }
    ///         message.acker.ack().await?;
    ///     }
    ///     Ok(())
    /// }
    /// ```
    pub fn consume(
        self,
        c: consumer::Consume<'_>,
    ) -> impl dope_fiber::Op<Output = Result<consumer::Consumer<'c>, crate::Error>> {
        part::Safe(dope_fiber::block! {
            let ask = query::Query::Consume(self.number, c.space()?, c.longest);
            let stream = c.stream(self.number.at)?;
            let mut flow = self.conn.hold.flow(ask, stream);
            let tag = flow.next().into_owned().await?;
            Ok(consumer::Consumer {
                flow,
                channel: self,
                tag: tag.ok_or(crate::Error::Broken("missing consume-ok"))?,
            })
        })
    }

    /// one message, or `None` if the queue is empty; a body above 16 MiB is not kept
    pub fn get(
        &self,
        m: basic::Get<'_>,
    ) -> conn::Next<
        'c,
        impl for<'l> part::Try<Good<'l> = Option<&'l [u8]>, Bad = crate::Error> + Unpin,
    > {
        let ask = query::Query::Get(self.number, m.no_ack);
        conn::Next {
            ask: self.conn.hold.ask(ask, call::Call(self.number.at, m)),
            conn: self.conn,
            number: self.number,
        }
    }
}
