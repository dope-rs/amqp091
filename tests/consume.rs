pub mod common;
use amqp091::{basic, channel, queue, wire};
use dope_test::alloc;
use o3::data::bytes::write;
use std::{task, time};

#[global_allocator]
static ALLOC: alloc::Tracker = alloc::Tracker;

fn stream() -> common::Peer {
    let mut p = common::Peer::default();
    listen(&mut p, 256);
    p
}

fn message(count: usize) -> Vec<u8> {
    tagged(count, 42, &[7; 2048])
}

fn tagged(count: usize, id: u64, body: &[u8]) -> Vec<u8> {
    use amqp091::Properties;
    let mut buf = [0; 4096];
    let mut out = write::Window::new(&mut buf);
    wire::Head::write(
        1,
        basic::Deliver {
            consumer_tag: "t",
            delivery_tag: id,
            exchange: "x".into(),
            routing_key: "k".into(),
            ..Default::default()
        },
        &mut out,
    )
    .expect("deliver");
    wire::Parts::write(
        1,
        &Properties::default(),
        body,
        (8 + body.len().div_ceil(count)).max(22),
        &mut out,
    )
    .expect("body");
    let count = out.count();
    buf[..count].to_vec()
}

#[pin_project::pin_project]
struct With<'a, F>(&'a mut common::Peer, #[pin] F);

impl<F: dope_fiber::Await> dope_fiber::Await for With<'_, F> {
    type Output<'l> = F::Output<'l>;
    fn look<'l>(
        self: std::pin::Pin<&mut Self>,
        turn: &mut dope_fiber::Turn<'_>,
        loan: dope_fiber::Loan<'l>,
    ) -> task::Poll<Self::Output<'l>> {
        use dope_fiber::Op;
        let this = self.project();
        let span = alloc::Span::begin();
        let _ = std::pin::Pin::new(&mut **this.0).poll(turn);
        this.0.spent += span.finish().allocs;
        this.1.look(turn, loan)
    }
}

struct Read(Option<common::Peer>, usize, bool);
#[dope_fiber::service]
impl Read {
    async fn serve(&mut self, broker: amqp091::Broker) -> Result<(), amqp091::Error> {
        let n = self.1;
        let cancel = self.2;
        let mut p = self.0.take().expect("peer");
        let conn = With(&mut p, broker.connection()).await?;
        let channel = With(&mut p, conn.channel()).await?;
        let mut c = With(
            &mut p,
            channel.consume(amqp091::Consume {
                queue: "q",
                ..Default::default()
            }),
        )
        .await?;
        assert_eq!(c.tag(), "t");
        for i in 0..n {
            let mut watch = (cancel && i == 0).then(|| (alloc::Span::begin(), p.spent));
            if cancel {
                With(&mut p, c.ready()).await?;
            }
            if cancel && i > 0 {
                watch = Some((alloc::Span::begin(), p.spent));
            }
            let d = With(&mut p, c.next().timeout(time::Duration::from_secs(2)))
                .await?
                .expect("delivery");
            if let Some((span, spent)) = watch {
                assert_eq!(span.finish().allocs, p.spent - spent);
            }
            assert_eq!(d.body.expect("kept"), &[7; 2048]);
            if cancel && i == 0 {
                let m = d.to_owned();
                assert_eq!(m.exchange, b"x");
                assert_eq!(m.properties()?, d.properties()?);
            }
            With(&mut p, d.acker.ack()).await?;
        }
        if cancel {
            assert!(With(&mut p, c.next()).await?.is_none());
        }
        p.await;
        Ok(())
    }
}

fn send(p: &mut common::Peer, count: usize) {
    p.bytes(message(count));
    p.want(
        1,
        basic::Ack {
            delivery_tag: 42,
            multiple: false,
        },
    );
}

#[test]
fn deliver() {
    let mut p = stream();
    for count in [1, 2, 40] {
        send(&mut p, count);
    }
    p.say(1, basic::Cancel { consumer_tag: "t" });
    p.want(1, basic::CancelOk { consumer_tag: "t" });
    common::Peer::run(Read(Some(p), 3, true));
}

#[test]
#[ignore = "perf stat"]
fn perf() {
    let mut p = stream();
    send(&mut p, 1);
    p.repeat = 100_000;
    common::Peer::run(Read(Some(p), 100_000, false));
}

struct Left(Option<common::Peer>);
#[dope_fiber::service]
impl Left {
    async fn serve(&mut self, broker: amqp091::Broker) -> Result<(), amqp091::Error> {
        let mut p = self.0.take().expect("peer");
        let conn = With(&mut p, broker.connection()).await?;
        let ch = With(&mut p, conn.channel()).await?;
        let mut c = With(
            &mut p,
            ch.consume(amqp091::Consume {
                queue: "q",
                ..Default::default()
            }),
        )
        .await?;
        let a = With(&mut p, c.next()).await?.expect("message").acker;
        drop(c);
        let b = With(&mut p, conn.channel()).await?;
        assert!(a.nack(true).await.is_err());
        (b.close(), p).join().await.0
    }
}

#[test]
fn left() {
    let mut p = common::Peer::narrow(1);
    listen(&mut p, 256);
    p.bytes(message(1));
    for i in 0..2 {
        p.want(
            1,
            channel::Close {
                reply_code: 200,
                ..Default::default()
            },
        );
        p.say(1, channel::CloseOk {});
        if i == 0 {
            p.open(1);
        }
    }
    common::Peer::run(Left(Some(p)));
}

struct Fetch(Option<common::Peer>);

#[dope_fiber::service]
impl Fetch {
    async fn serve(&mut self, broker: amqp091::Broker) -> Result<(), amqp091::Error> {
        let mut p = self.0.take().expect("peer");
        let c = With(&mut p, broker.connection()).await?;
        let a = With(&mut p, c.channel()).await?;
        let b = With(&mut p, c.channel()).await?;
        assert!(With(&mut p, a.get(basic::Get::default())).await?.is_none());
        let got = With(&mut p, b.get(basic::Get::default()))
            .await?
            .expect("get-ok");
        assert_eq!(got.message_count, Some(7));
        assert_eq!(got.body.expect("kept"), b"hey");
        With(&mut p, got.acker.reject(true)).await?;
        let other = With(&mut p, a.get(basic::Get::default()))
            .await?
            .expect("empty");
        assert!(other.body.expect("kept").is_empty());
        let ack = other.acker;
        With(&mut p, a.close()).await?;
        assert_eq!(ack.ack().await, Err(amqp091::Error::Stale(1)));
        p.await;
        Ok(())
    }
}

#[test]
fn get() {
    let mut p = common::Peer::default();
    p.chunk = 3;
    p.open(2);
    p.want(1, basic::Get::default());
    p.say(1, basic::GetEmpty {});
    for (at, body) in [(2, b"hey".as_slice()), (1, b"")] {
        p.want(at, basic::Get::default());
        let mut buf = [0; 256];
        let mut out = write::Window::new(&mut buf);
        wire::Head::write(
            at,
            basic::GetOk {
                message_count: 7,
                delivery_tag: 55,
                ..Default::default()
            },
            &mut out,
        )
        .expect("get-ok");
        use amqp091::wire::FRAME;
        wire::Parts::write(at, &Default::default(), body, FRAME, &mut out).expect("message");
        let count = out.count();
        p.bytes(buf[..count].to_vec());
        if at == 2 {
            p.want(
                at,
                basic::Reject {
                    delivery_tag: 55,
                    requeue: true,
                },
            );
        }
    }
    p.want(
        1,
        channel::Close {
            reply_code: 200,
            ..Default::default()
        },
    );
    p.say(1, channel::CloseOk {});
    common::Peer::run(Fetch(Some(p)));
}

/// `prefetch` 3, and bodies of 2048 bytes at most
fn few() -> amqp091::Consume<'static> {
    use std::num::NonZeroU16;
    amqp091::Consume {
        queue: "q",
        prefetch: NonZeroU16::new(3).expect("three"),
        longest: 2048,
        ..Default::default()
    }
}

fn listen(p: &mut common::Peer, prefetch: u16) {
    p.want(
        1,
        basic::Qos {
            prefetch_count: prefetch,
            ..Default::default()
        },
    );
    p.want(
        1,
        basic::Consume {
            queue: "q",
            ..Default::default()
        },
    );
    p.say(1, basic::QosOk {});
    p.say(1, basic::ConsumeOk { consumer_tag: "t" });
}

struct Full(Option<common::Peer>);

#[dope_fiber::service]
impl Full {
    async fn serve(&mut self, broker: amqp091::Broker) -> Result<(), amqp091::Error> {
        let mut p = self.0.take().expect("peer");
        let conn = With(&mut p, broker.connection()).await?;
        let ch = With(&mut p, conn.channel()).await?;
        let other = With(&mut p, conn.channel()).await?;
        let mut c = With(&mut p, ch.consume(few())).await?;
        With(&mut p, c.ready()).await?;
        With(&mut p, other.call(queue::Purge::default())).await?;
        for id in 1..=3 {
            let d = With(&mut p, c.next()).await?.expect("unread");
            assert_eq!(d.body.expect("kept").len(), 2048, "{id}");
        }
        (c.close(), p).join().await.0
    }
}

/// a consumer that nobody reads stands in nobody's way
#[test]
fn full() {
    let mut p = common::Peer::default();
    p.open(2);
    listen(&mut p, 3);
    p.bytes((1..=3).flat_map(|id| tagged(1, id, &[7; 2048])).collect());
    p.want(2, queue::Purge::default());
    p.say(2, queue::PurgeOk { message_count: 0 });
    p.want(
        1,
        channel::Close {
            reply_code: 200,
            ..Default::default()
        },
    );
    p.say(1, channel::CloseOk {});
    common::Peer::run(Full(Some(p)));
}

struct Longer(Option<common::Peer>);

#[dope_fiber::service]
impl Longer {
    async fn serve(&mut self, broker: amqp091::Broker) -> Result<(), amqp091::Error> {
        use amqp091::Long;
        let mut p = self.0.take().expect("peer");
        let conn = With(&mut p, broker.connection()).await?;
        let ch = With(&mut p, conn.channel()).await?;
        let mut c = With(&mut p, ch.consume(few())).await?;
        for (id, size) in [(1, Ok(2048)), (2, Err(Long(2049))), (3, Ok(1))] {
            let d = With(&mut p, c.next()).await?.expect("message");
            assert_eq!(d.exchange, "x");
            assert_eq!(d.body.map(<[u8]>::len), size, "{id}");
            if size.is_err() {
                assert_eq!(d.to_owned().body, Err(Long(2049)));
                With(&mut p, d.acker.reject(false)).await?;
            } else {
                With(&mut p, d.acker.ack()).await?;
            }
        }
        p.await;
        Ok(())
    }
}

/// a body above `longest` is not kept, its message stays in its place
#[test]
fn long() {
    for (count, cut) in [(1, 100), (1, 2100), (3, 100), (3, 2100)] {
        let mut p = common::Peer::default();
        listen(&mut p, 3);
        let mut all = tagged(1, 1, &[7; 2048]);
        let rest = all.len() + cut;
        all.extend(tagged(count, 2, &[7; 2049]));
        all.extend(tagged(1, 3, &[7]));
        let rest = all.split_off(rest);
        p.bytes(all);
        p.bytes(rest);
        let reject = basic::Reject {
            delivery_tag: 2,
            requeue: false,
        };
        let ack = |id| basic::Ack {
            delivery_tag: id,
            multiple: false,
        };
        p.want(1, ack(1));
        p.want(1, reject);
        p.want(1, ack(3));
        common::Peer::run(Longer(Some(p)));
    }
}

struct Most(Option<common::Peer>);

#[dope_fiber::service]
impl Most {
    async fn serve(&mut self, broker: amqp091::Broker) -> Result<(), amqp091::Error> {
        let mut p = self.0.take().expect("peer");
        let conn = With(&mut p, broker.connection()).await?;
        let ch = With(&mut p, conn.channel()).await?;
        let other = With(&mut p, conn.channel()).await?;
        let longest = amqp091::Consume::most(few().prefetch).expect("space");
        let wide = amqp091::Consume {
            longest: longest + 1,
            ..few()
        };
        let Err(amqp091::Error::Long { most, .. }) = With(&mut p, other.consume(wide)).await else {
            panic!("one byte too many")
        };
        assert_eq!(most, longest as usize);
        let all = amqp091::Consume { longest, ..few() };
        let _consumer = With(&mut p, ch.consume(all)).await?;
        p.await;
        Ok(())
    }
}

#[test]
fn most() {
    let mut p = common::Peer::default();
    p.open(2);
    p.want(
        2,
        channel::Close {
            reply_code: 200,
            ..Default::default()
        },
    );
    listen(&mut p, 3);
    p.say(2, channel::CloseOk {});
    common::Peer::run(Most(Some(p)));
}

struct Behind(Option<common::Peer>);

#[dope_fiber::service]
impl Behind {
    async fn serve(&mut self, broker: amqp091::Broker) -> Result<(), amqp091::Error> {
        let mut p = self.0.take().expect("peer");
        let conn = With(&mut p, broker.connection()).await?;
        let ch = With(&mut p, conn.channel()).await?;
        let other = With(&mut p, conn.channel()).await?;
        let all = amqp091::Consume {
            queue: "q",
            ..Default::default()
        };
        let mut c = With(&mut p, ch.consume(all)).await?;
        assert!(With(&mut p, c.next()).await.is_err());
        let purge = other.call(queue::Purge::default());
        (purge, p).join().await.0.map(drop)
    }
}

/// a closing channel of RabbitMQ goes on delivering for a moment
#[test]
fn behind() {
    let mut p = common::Peer::default();
    p.open(2);
    listen(&mut p, 256);
    p.say(
        1,
        channel::Close {
            reply_code: 406,
            ..Default::default()
        },
    );
    p.want(1, channel::CloseOk {});
    p.want(2, queue::Purge::default());
    let mut late = message(2).repeat(3);
    let rest = late.split_off(5000);
    p.bytes(late);
    p.bytes(rest);
    p.say(2, queue::PurgeOk { message_count: 0 });
    common::Peer::run(Behind(Some(p)));
}

struct Odd(Option<common::Peer>);

#[dope_fiber::service]
impl Odd {
    async fn serve(&mut self, broker: amqp091::Broker) -> Result<(), amqp091::Error> {
        let mut p = self.0.take().expect("peer");
        let conn = With(&mut p, broker.connection()).await?;
        let ch = With(&mut p, conn.channel()).await?;
        let mut c = With(&mut p, ch.consume(few())).await?;
        for id in 1..=2 {
            let d = With(&mut p, c.next()).await?.expect("message");
            assert_eq!(d.routing_key.to_str().is_err(), id == 1);
            assert_eq!(d.properties().is_err(), id == 2);
            With(&mut p, d.acker.reject(false)).await?;
        }
        p.await;
        Ok(())
    }
}

/// a name or a property that is not UTF-8 comes with its message
#[test]
fn odd() {
    let mut p = common::Peer::default();
    listen(&mut p, 3);
    let mut key = tagged(1, 1, b"hi");
    let at = key.windows(2).position(|two| two == [1, b'k']);
    key[at.expect("key") + 1] = 0xff;
    p.bytes(key);
    let mut head = common::Peer::frame(
        1,
        basic::Deliver {
            consumer_tag: "t",
            delivery_tag: 2,
            exchange: "x".into(),
            routing_key: "k".into(),
            ..Default::default()
        },
    );
    // a `correlation_id` of one byte, and no body
    head.extend([
        2, 0, 1, 0, 0, 0, 16, 0, 60, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 4, 0, 1,
    ]);
    head.extend([0xff, 0xce]);
    p.bytes(head);
    for id in 1..=2 {
        p.want(
            1,
            basic::Reject {
                delivery_tag: id,
                requeue: false,
            },
        );
    }
    common::Peer::run(Odd(Some(p)));
}

struct Unread(Option<common::Peer>);

#[dope_fiber::service]
impl Unread {
    async fn serve(&mut self, broker: amqp091::Broker) -> Result<(), amqp091::Error> {
        use dope_fiber::Op;
        let mut p = self.0.take().expect("peer");
        let conn = With(&mut p, broker.connection()).await?;
        let ch = With(&mut p, conn.channel()).await?;
        let mut c = With(&mut p, ch.consume(few())).await?;
        With(&mut p, c.ready()).await?;
        let end = c.close().timeout(time::Duration::from_secs(1));
        (end, p).join().await.0
    }
}

#[test]
fn unread() {
    let mut p = common::Peer::default();
    listen(&mut p, 3);
    p.bytes(message(1).repeat(3));
    p.want(
        1,
        channel::Close {
            reply_code: 200,
            ..Default::default()
        },
    );
    p.say(1, channel::CloseOk {});
    common::Peer::run(Unread(Some(p)));
}

struct Shut(Option<common::Peer>, bool);

#[dope_fiber::service]
impl Shut {
    async fn serve(&mut self, broker: amqp091::Broker) -> Result<(), amqp091::Error> {
        let mut p = self.0.take().expect("peer");
        let conn = With(&mut p, broker.connection()).await?;
        let ch = With(&mut p, conn.channel()).await?;
        let mut c = With(
            &mut p,
            ch.consume(amqp091::Consume {
                queue: "q",
                ..Default::default()
            }),
        )
        .await?;
        if self.1 {
            use amqp091::Fault;
            assert!(matches!(
                With(&mut p, c.next()).await,
                Err(amqp091::Error::Fault(Fault::Closed(404)))
            ));
            p.await;
            Ok(())
        } else {
            assert!(matches!(
                With(&mut p, c.next().timeout(time::Duration::from_millis(5))).await,
                Err(amqp091::Error::Late)
            ));
            (c.close(), p).join().await.0
        }
    }
}

#[test]
fn timeout() {
    let mut p = stream();
    p.want(
        1,
        channel::Close {
            reply_code: 200,
            ..Default::default()
        },
    );
    p.say(1, channel::CloseOk {});
    common::Peer::run(Shut(Some(p), false));
}

#[test]
fn removed() {
    let mut p = stream();
    p.say(
        1,
        channel::Close {
            reply_code: 404,
            reply_text: "token missing".into(),
            ..Default::default()
        },
    );
    p.want(1, channel::CloseOk {});
    common::Peer::run(Shut(Some(p), true));
}

struct Beside(Option<common::Peer>);

#[dope_fiber::fiber]
async fn named<'c>(
    ch: amqp091::Channel<'c>,
) -> Result<(amqp091::Consumer<'c>, String), amqp091::Error> {
    let name = ch.call(queue::Declare::default()).await?.queue;
    let c = ch
        .consume(amqp091::Consume {
            queue: &name,
            ..Default::default()
        })
        .await?;
    Ok((c, name))
}

#[dope_fiber::service]
impl Beside {
    async fn serve(&mut self, broker: amqp091::Broker) -> Result<(), amqp091::Error> {
        let mut p = self.0.take().expect("peer");
        let conn = With(&mut p, broker.connection()).await?;
        let ch = With(&mut p, conn.channel()).await?;
        let (mut c, name) = With(&mut p, named(ch)).await?;
        assert_eq!(name, "q");
        let ack = With(&mut p, c.next()).await?.expect("first").acker;
        let (ready, sent, ()) = (c.ready(), ack.ack(), p).join().await;
        sent?;
        ready?;
        assert!(c.next().await?.is_none());
        Ok(())
    }
}

#[test]
fn beside() {
    let mut p = common::Peer::default();
    p.want(1, queue::Declare::default());
    p.say(
        1,
        queue::DeclareOk {
            queue: "q".into(),
            ..Default::default()
        },
    );
    listen(&mut p, 256);
    send(&mut p, 1);
    p.say(1, basic::Cancel { consumer_tag: "t" });
    p.want(1, basic::CancelOk { consumer_tag: "t" });
    common::Peer::run(Beside(Some(p)));
}

struct Batch(Option<common::Peer>);

#[dope_fiber::service]
impl Batch {
    async fn serve(&mut self, broker: amqp091::Broker) -> Result<(), amqp091::Error> {
        use dope_fiber::Op;
        let mut p = self.0.take().expect("peer");
        let conn = With(&mut p, broker.connection()).await?;
        let ch = With(&mut p, conn.channel()).await?;
        let mut c = With(
            &mut p,
            ch.consume(amqp091::Consume {
                queue: "q",
                ..Default::default()
            }),
        )
        .await?;
        let first = With(&mut p, c.next()).await?.expect("first").acker;
        let second = c.next().await?.expect("second").acker;
        let third = c.next().await?.expect("third").acker;
        let fourth = c.next().await?.expect("fourth").acker;
        assert_eq!(second.ack().now_or_never().await, Some(Ok(())));
        assert_eq!(third.through().now_or_never().await, Some(Ok(())));
        first.ack().await?;
        fourth.ack().await?;
        for _ in 5..=67 {
            c.next().await?.expect("backlog").acker.ack().await?;
        }
        (c.close(), p).join().await.0
    }
}

#[test]
fn batch() {
    let mut p = stream();
    p.bytes((1..=67).flat_map(|tag| tagged(1, tag, &[7; 32])).collect());
    for id in 2..=67 {
        p.want(
            1,
            basic::Ack {
                delivery_tag: id,
                multiple: id == 3,
            },
        );
    }
    p.want(
        1,
        channel::Close {
            reply_code: 200,
            ..Default::default()
        },
    );
    p.say(1, channel::CloseOk {});
    common::Peer::run(Batch(Some(p)));
}
