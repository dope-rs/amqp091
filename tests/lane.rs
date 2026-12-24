pub mod common;
use amqp091::{basic, channel, confirm, connection, queue, tx, wire};
use std::{mem, time};

struct Refuse(Option<common::Peer>, u16);

#[dope_fiber::service]
impl Refuse {
    async fn serve(&mut self, broker: amqp091::Broker) -> Result<(), amqp091::Error> {
        let (result, ()) = (broker.connection(), self.0.take().expect("peer"))
            .join()
            .await;
        let Err(amqp091::Error::Fault(amqp091::Fault::Denied(reason))) = result else {
            panic!("login")
        };
        if self.1 != 0 {
            assert!(
                matches!(reason,amqp091::Error::Closed{code,text,..} if *code==self.1 && text.as_ref()=="refused ***** *****"),
                "{reason}"
            );
        }
        Ok(())
    }
}

#[test]
fn refused() {
    for code in [403, 530] {
        let mut p = common::Peer::start(9);
        if code == 530 {
            p.tune(8);
        }
        p.say(
            0,
            connection::Close {
                reply_code: code,
                reply_text: "refused token token".into(),
                ..Default::default()
            },
        );
        p.want(0, connection::CloseOk {});
        common::Peer::run(Refuse(Some(p), code));
    }
    common::Peer::run(Refuse(Some(common::Peer::start(8)), 0));
}

struct Calls(Option<common::Peer>);
#[dope_fiber::service]
impl Calls {
    async fn serve(&mut self, broker: amqp091::Broker) -> Result<(), amqp091::Error> {
        let app = async move {
            let c = broker.connection().await?;
            let a = c.channel().await?;
            let b = c.channel().await?;
            let (x, y, z) = (
                a.call(queue::Purge::default()),
                a.call(queue::Purge::default()),
                b.call(queue::Declare::default()),
            )
                .join()
                .await;
            assert_eq!(x?.message_count, 1);
            assert_eq!(y?.message_count, 2);
            assert!(
                matches!(z,Err(amqp091::Error::Closed{code:404,text,class:50,method:10}) if &*text=="***** missing")
            );
            mem::drop(b);
            mem::drop(a);
            c.close(200, "done").await
        };
        (app, self.0.take().expect("peer")).join().await.0
    }
}

#[test]
fn answers() {
    let mut p = common::Peer::default();
    p.chunk = 1;
    p.open(2);
    p.want(1, queue::Purge::default());
    p.want(1, queue::Purge::default());
    p.want(2, queue::Declare::default());
    p.say(
        2,
        channel::Close {
            reply_code: 404,
            reply_text: "token missing".into(),
            class_id: 50,
            method_id: 10,
        },
    );
    p.want(2, channel::CloseOk {});
    for count in [1, 2] {
        p.say(
            1,
            queue::PurgeOk {
                message_count: count,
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
    p.want(
        0,
        connection::Close {
            reply_code: 200,
            reply_text: "done".into(),
            ..Default::default()
        },
    );
    p.say(0, connection::CloseOk {});
    common::Peer::run(Calls(Some(p)));
}

struct Crossed(Option<common::Peer>, bool);

#[dope_fiber::service]
impl Crossed {
    async fn serve(&mut self, broker: amqp091::Broker) -> Result<(), amqp091::Error> {
        let is_told = self.1;
        let app = async move {
            let c = broker.connection().await?;
            let ch = c.channel().await?;
            if is_told {
                assert!(ch.close().await.is_err());
            } else {
                mem::drop(ch);
            }
            c.channel().await?.close().await
        };
        (app, self.0.take().expect("peer")).join().await.0
    }
}

#[test]
fn crossed() {
    for is_told in [true, false] {
        let mut p = common::Peer::narrow(1);
        let ours = channel::Close {
            reply_code: 200,
            ..Default::default()
        };
        p.want(1, &ours);
        p.say(
            1,
            channel::Close {
                reply_code: 404,
                ..Default::default()
            },
        );
        p.want(1, channel::CloseOk {});
        p.say(1, channel::CloseOk {});
        p.open(1);
        p.want(1, &ours);
        p.say(1, channel::CloseOk {});
        common::Peer::run(Crossed(Some(p), is_told));
    }
}

struct Torn(Option<common::Peer>);

#[dope_fiber::service]
impl Torn {
    async fn serve(&mut self, broker: amqp091::Broker) -> Result<(), amqp091::Error> {
        let app = async move {
            let c = broker.connection().await?;
            let a = c.channel().await?;
            let b = c.channel().await?;
            let end = a.call(queue::Purge::default()).await;
            assert!(
                matches!(&end, Err(amqp091::Error::Closed { code: 404, text, .. })
                    if text.ends_with("가\u{fffd}...")),
                "{end:?}"
            );
            b.call(queue::Purge::default()).await.map(drop)
        };
        (app, self.0.take().expect("peer")).join().await.0
    }
}

/// RabbitMQ cuts a long text at 252 bytes and adds "..."
#[test]
fn torn() {
    let mut p = common::Peer::default();
    p.open(2);
    p.want(1, queue::Purge::default());
    let text = "가".repeat(84) + "...";
    let mut bytes = common::Peer::frame(
        1,
        channel::Close {
            reply_code: 404,
            reply_text: text.as_str().into(),
            class_id: 50,
            method_id: 30,
        },
    );
    // moves the cut into the last letter
    bytes.remove(14 + 251);
    bytes[6] -= 1;
    bytes[13] -= 1;
    p.bytes(bytes);
    p.want(1, channel::CloseOk {});
    p.want(2, queue::Purge::default());
    p.say(2, queue::PurgeOk { message_count: 0 });
    common::Peer::run(Torn(Some(p)));
}

struct Latin(Option<common::Peer>);

#[dope_fiber::service]
impl Latin {
    async fn serve(&mut self, broker: amqp091::Broker) -> Result<(), amqp091::Error> {
        let app = async move {
            let c = broker.connection().await?;
            let ch = c.channel().await?;
            ch.call(confirm::Select {}).await?;
            use amqp091::Publish;
            let must = Publish {
                mandatory: true,
                ..Default::default()
            };
            let end = ch.publish(must).await;
            assert!(
                matches!(&end, Err(amqp091::Error::Returned { text, .. }) if &**text == "\u{fffd}"),
                "{end:?}"
            );
            ch.call(queue::Purge::default()).await.map(drop)
        };
        let (end, ()) = (app, self.0.take().expect("peer")).join().await;
        let unknown = amqp091::Error::Unknown {
            name: "queue.purge",
            why: Some(amqp091::Fault::Closed(320)),
        };
        assert_eq!(end, Err(unknown));
        Ok(())
    }
}

/// RabbitMQ 3.13 writes its texts in Latin-1
fn latin(at: u16, m: impl wire::Frame) -> Vec<u8> {
    let mut bytes = common::Peer::frame(at, m);
    let odd = bytes.iter().position(|&b| b == b'?').expect("mark");
    bytes[odd] = 0xe9;
    bytes
}

#[test]
fn odd() {
    let close = |code| connection::Close {
        reply_code: code,
        reply_text: "?".into(),
        ..Default::default()
    };
    let mut p = common::Peer::start(9);
    p.bytes(latin(0, close(403)));
    p.want(0, connection::CloseOk {});
    common::Peer::run(Refuse(Some(p), 0));

    let mut p = common::Peer::default();
    p.want(1, confirm::Select {});
    p.say(1, confirm::SelectOk {});
    let publish = basic::Publish {
        mandatory: true,
        ..Default::default()
    };
    p.sent([common::Peer::frame(1, publish), EMPTY.to_vec()].concat());
    let back = basic::Return {
        reply_code: 312,
        reply_text: "?".into(),
        ..Default::default()
    };
    p.bytes([latin(1, back), EMPTY.to_vec()].concat());
    p.want(1, queue::Purge::default());
    p.say(
        1,
        basic::Ack {
            delivery_tag: 1,
            multiple: false,
        },
    );
    p.bytes(latin(0, connection::Blocked { reason: "?".into() }));
    p.bytes(latin(0, close(320)));
    p.want(0, connection::CloseOk {});
    common::Peer::run(Latin(Some(p)));
}

/// a content header on channel 1 without properties or body
const EMPTY: &[u8] = b"\x02\0\x01\0\0\0\x0e\0\x3c\0\0\0\0\0\0\0\0\0\0\0\0\xce";

struct Again(Option<common::Peer>);

#[dope_fiber::service]
impl Again {
    async fn serve(&mut self, broker: amqp091::Broker) -> Result<(), amqp091::Error> {
        let app = async move {
            let c = broker.connection().await?;
            let ch = c.channel().await?;
            let end = ch.call(queue::Purge::default()).await;
            assert!(matches!(end, Err(amqp091::Error::Closed { code: 406, .. })));
            mem::drop(ch);
            let ch = c.channel().await?;
            ch.call(queue::Purge::default()).await.map(drop)
        };
        (app, self.0.take().expect("peer")).join().await.0
    }
}

#[test]
fn again() {
    let mut p = common::Peer::narrow(1);
    p.want(1, queue::Purge::default());
    let close = channel::Close {
        reply_code: 406,
        class_id: 50,
        method_id: 30,
        ..Default::default()
    };
    p.say(1, &close);
    p.want(1, channel::CloseOk {});
    p.say(1, &close);
    p.want(1, channel::Open {});
    p.say(1, &close);
    let old = basic::Deliver {
        delivery_tag: 1,
        ..Default::default()
    };
    let old = [common::Peer::frame(1, old), EMPTY.to_vec()].concat();
    p.bytes(old.clone());
    p.say(1, channel::OpenOk {});
    p.want(1, queue::Purge::default());
    p.bytes(old);
    p.say(1, queue::PurgeOk { message_count: 0 });
    common::Peer::run(Again(Some(p)));
}

struct Rest(Option<common::Peer>);

#[dope_fiber::service]
impl Rest {
    async fn serve(&mut self, broker: amqp091::Broker) -> Result<(), amqp091::Error> {
        let app = async move {
            let c = broker.connection().await?;
            for _ in 0..4 {
                c.channel().await?.close().await?;
            }
            c.close(200, "").await
        };
        (app, self.0.take().expect("peer")).join().await.0
    }
}

/// a number that was just closed is taken last
#[test]
fn rest() {
    let ours = || channel::Close {
        reply_code: 200,
        ..Default::default()
    };
    let mut p = common::Peer::narrow(3);
    p.want(1, ours());
    p.say(1, channel::CloseOk {});
    for at in [2, 3, 1] {
        p.open(at);
        p.want(at, ours());
        p.say(at, channel::CloseOk {});
    }
    p.want(
        0,
        connection::Close {
            reply_code: 200,
            ..Default::default()
        },
    );
    p.say(0, connection::CloseOk {});
    common::Peer::run(Rest(Some(p)));
}

struct Last(Option<common::Peer>);

#[dope_fiber::service]
impl Last {
    async fn serve(&mut self, broker: amqp091::Broker) -> Result<(), amqp091::Error> {
        let app = async move {
            let c = broker.connection().await?;
            mem::drop(c.channel().await?);
            c.close(200, "").await
        };
        (app, self.0.take().expect("peer")).join().await.0
    }
}

/// nothing follows our `connection.close`
#[test]
fn last() {
    let mut p = common::Peer::default();
    p.want(
        1,
        channel::Close {
            reply_code: 200,
            ..Default::default()
        },
    );
    p.want(
        0,
        connection::Close {
            reply_code: 200,
            ..Default::default()
        },
    );
    p.say(1, channel::Flow { active: false });
    p.say(1, channel::Close::default());
    p.say(0, connection::CloseOk {});
    common::Peer::run(Last(Some(p)));
}

struct Drops(Option<common::Peer>, bool);

#[dope_fiber::service]
impl Drops {
    async fn serve(&mut self, broker: amqp091::Broker) -> Result<(), amqp091::Error> {
        let is_busy = self.1;
        let app = async move {
            let c = broker.connection().await?;
            let ch = c.channel().await?;
            if is_busy {
                let half = ch.call(tx::Commit {});
                let half = half.timeout(time::Duration::from_millis(5)).await;
                assert!(half.is_err());
            }
            mem::drop(ch);
            // shorter than a heartbeat, and nothing is asked
            use dope_fiber::time::sleep;
            sleep(time::Duration::from_millis(300)).await;
            c.close(200, "").await
        };
        (app, self.0.take().expect("peer")).join().await.0
    }
}

/// a dropped channel is closed at once, but not before its commit has ended
#[test]
fn drops() {
    for is_busy in [false, true] {
        let mut p = common::Peer::default();
        if is_busy {
            p.want(1, tx::Commit {});
            p.rest(20);
            p.say(1, tx::CommitOk {});
        }
        p.want(
            1,
            channel::Close {
                reply_code: 200,
                ..Default::default()
            },
        );
        p.say(1, channel::CloseOk {});
        p.want(
            0,
            connection::Close {
                reply_code: 200,
                ..Default::default()
            },
        );
        p.say(0, connection::CloseOk {});
        common::Peer::run(Drops(Some(p), is_busy));
    }
}

struct Given(Option<common::Peer>);

#[dope_fiber::service]
impl Given {
    async fn serve(&mut self, broker: amqp091::Broker) -> Result<(), amqp091::Error> {
        let app = async move {
            let c = broker.connection().await?;
            let first = c.channel().timeout(time::Duration::from_millis(5)).await;
            assert!(matches!(first, Err(amqp091::Error::Late)));
            let ch = c.channel().await?;
            ch.call(queue::Purge::default()).await.map(drop)
        };
        (app, self.0.take().expect("peer")).join().await.0
    }
}

#[test]
fn given() {
    let mut p = common::Peer::start(9);
    p.tune(1);
    p.say(0, connection::OpenOk {});
    p.want(1, channel::Open {});
    p.want(
        1,
        channel::Close {
            reply_code: 200,
            ..Default::default()
        },
    );
    p.say(1, channel::OpenOk {});
    p.say(1, channel::CloseOk {});
    p.open(1);
    p.want(1, queue::Purge::default());
    p.say(1, queue::PurgeOk { message_count: 0 });
    common::Peer::run(Given(Some(p)));
}

struct Behind(Option<common::Peer>);

#[dope_fiber::service]
impl Behind {
    async fn serve(&mut self, broker: amqp091::Broker) -> Result<(), amqp091::Error> {
        let app = async move {
            let c = broker.connection().await?;
            let a = c.channel().await?;
            let b = c.channel().await?;
            let look = queue::Declare {
                passive: true,
                ..Default::default()
            };
            let (one, two, three, four) = (
                a.call(queue::Purge::default()),
                a.call(queue::Purge::default()),
                b.call(queue::Purge::default()),
                b.call(look),
            )
                .join()
                .await;
            assert!(matches!(
                one,
                Err(amqp091::Error::Closed {
                    class: 50,
                    method: 30,
                    ..
                })
            ));
            assert_eq!(two, Err(amqp091::Fault::Closed(404).into()));
            let closed = amqp091::Fault::Closed(406);
            let unknown = amqp091::Error::Unknown {
                name: "queue.purge",
                why: Some(closed),
            };
            assert_eq!(three, Err(unknown));
            assert_eq!(four, Err(closed.into()));
            Ok(())
        };
        (app, self.0.take().expect("peer")).join().await.0
    }
}

#[test]
fn behind() {
    let mut p = common::Peer::default();
    p.open(2);
    p.want(1, queue::Purge::default());
    p.want(1, queue::Purge::default());
    p.want(2, queue::Purge::default());
    p.want(
        2,
        queue::Declare {
            passive: true,
            ..Default::default()
        },
    );
    for (at, code, class, method) in [(1, 404, 50, 30), (2, 406, 0, 0)] {
        p.say(
            at,
            channel::Close {
                reply_code: code,
                reply_text: "".into(),
                class_id: class,
                method_id: method,
            },
        );
        p.want(at, channel::CloseOk {});
    }
    common::Peer::run(Behind(Some(p)));
}

struct Held(Option<common::Peer>);

#[dope_fiber::service]
impl Held {
    async fn serve(&mut self, broker: amqp091::Broker) -> Result<(), amqp091::Error> {
        let app = async move {
            let c = broker.connection().await?;
            let ch = c.channel().await?;
            let late = async {
                let purge = ch.call(queue::Purge::default());
                purge.timeout(time::Duration::from_millis(5)).await
            };
            let (one, two) = (ch.call(tx::Commit {}), late).join().await;
            assert_eq!(two, Err(amqp091::Error::Late));
            one?;
            ch.close().await
        };
        (app, self.0.take().expect("peer")).join().await.0
    }
}

#[test]
fn held() {
    let mut p = common::Peer::default();
    p.want(1, tx::Commit {});
    p.rest(20);
    p.say(1, tx::CommitOk {});
    p.want(
        1,
        channel::Close {
            reply_code: 200,
            ..Default::default()
        },
    );
    p.say(1, channel::CloseOk {});
    common::Peer::run(Held(Some(p)));
}

struct Loss(Option<common::Peer>, amqp091::Fault);

#[dope_fiber::service]
impl Loss {
    async fn serve(&mut self, broker: amqp091::Broker) -> Result<(), amqp091::Error> {
        let app = async move {
            let conn = broker.connection().await?;
            let ch = conn.channel().await?;
            ch.call(queue::Purge::default()).await
        };
        let (r, ()) = (app, self.0.take().expect("peer")).join().await;
        let unknown = amqp091::Error::Unknown {
            name: "queue.purge",
            why: Some(self.1),
        };
        assert_eq!(r, Err(unknown));
        Ok(())
    }
}

#[test]
fn closed() {
    let mut p = common::Peer::default();
    p.want(1, queue::Purge::default());
    p.say(
        0,
        connection::Close {
            reply_code: 320,
            reply_text: "token disconnected".into(),
            ..Default::default()
        },
    );
    p.want(0, connection::CloseOk {});
    common::Peer::run(Loss(Some(p), amqp091::Fault::Closed(320)));
}

#[test]
fn broken() {
    let mut p = common::Peer::default();
    p.want(1, queue::Purge::default());
    p.say(1, queue::BindOk {});
    common::Peer::run(Loss(
        Some(p),
        amqp091::Fault::Broken("unexpected AMQP reply"),
    ));
}

#[test]
fn silence() {
    let mut p = common::Peer::default();
    p.chunk = 1;
    p.want(1, queue::Purge::default());
    let beat = vec![8, 0, 0, 0, 0, 0, 0, 206];
    p.bytes(beat.clone());
    for _ in 0..3 {
        p.sent(beat.clone());
    }
    common::Peer::run(Loss(Some(p), amqp091::Fault::Silent));
}

struct Reset(Option<common::Peer>);

#[dope_fiber::service]
impl Reset {
    async fn serve(&mut self, broker: amqp091::Broker) -> Result<(), amqp091::Error> {
        let app = async move {
            let c = broker.connection().await?;
            mem::drop(c.channel().await?);
            mem::drop(c.channel().await?);
            mem::drop(c);
            Ok(())
        };
        (app, self.0.take().expect("peer")).join().await.0
    }
}

#[test]
fn reset() {
    let mut p = common::Peer::narrow(1);
    p.want(
        1,
        channel::Close {
            reply_code: 200,
            ..Default::default()
        },
    );
    p.say(1, channel::CloseOk {});
    p.open(1);
    p.want(
        1,
        channel::Close {
            reply_code: 200,
            ..Default::default()
        },
    );
    p.want(
        0,
        connection::Close {
            reply_code: 200,
            ..Default::default()
        },
    );
    p.say(0, connection::CloseOk {});
    common::Peer::run(Reset(Some(p)));
}

#[test]
fn eof() {
    let mut p = common::Peer::start(9);
    p.bytes(Vec::new());
    common::Peer::run(Refuse(Some(p), 0));
}

struct Limit(Option<common::Peer>);

#[dope_fiber::service]
impl Limit {
    async fn serve(&mut self, broker: amqp091::Broker) -> Result<(), amqp091::Error> {
        let app = async move {
            let conn = broker.connection().await?;
            let ch = conn.channel().await?;
            use amqp091::Value;
            let args = [("big", Value::Text(&[1; 4096]))];
            let result = ch
                .call(queue::Declare {
                    arguments: args.as_slice().into(),
                    ..Default::default()
                })
                .await;
            assert!(matches!(
                result,
                Err(amqp091::Error::Long { most: 4096, .. })
            ));
            ch.close().await
        };
        (app, self.0.take().expect("peer")).join().await.0
    }
}

#[test]
fn limit() {
    let mut p = common::Peer::start(9);
    p.say(
        0,
        connection::Tune {
            channel_max: 8,
            frame_max: 4096,
            heartbeat: 2,
        },
    );
    p.want(
        0,
        connection::TuneOk {
            channel_max: 8,
            frame_max: 4096,
            heartbeat: 2,
        },
    );
    p.want(0, connection::Open { virtual_host: "/" });
    p.say(0, connection::OpenOk {});
    p.open(1);
    p.want(
        1,
        channel::Close {
            reply_code: 200,
            ..Default::default()
        },
    );
    p.say(1, channel::CloseOk {});
    common::Peer::run(Limit(Some(p)));
}

#[test]
fn words() {
    use dope_fiber::time::Elapsed;
    let unknown = |why| amqp091::Error::Unknown {
        name: "basic.publish",
        why,
    };
    let text = "basic.publish: unconfirmed, the broker may have taken it, ";
    let closed = amqp091::Fault::Closed(320);
    let long = format!("{text}Broker closed AMQP with code 320");
    assert_eq!(unknown(Some(closed)).to_string(), long);
    let long = format!("{text}no answer in the time given");
    assert_eq!(unknown(None).to_string(), long);
    for (error, is_open, is_away) in [
        (unknown(None), true, false),
        (Elapsed { sent: true }.into(), true, false),
        (Elapsed { sent: false }.into(), false, true),
        (closed.into(), false, true),
        (amqp091::Fault::Broken("frame").into(), false, false),
        (amqp091::Error::Nack, false, false),
        (amqp091::Error::Stale(1), false, false),
    ] {
        use dope::{Away, Unsure};
        use std::error::Error as _;
        assert_eq!(error.is_unsure(), is_open, "{error}");
        assert_eq!(error.is_away(), is_away, "{error}");
        let source = error.source();
        let is_told = source.is_some_and(|source| source.is::<Unsure>());
        assert_eq!(is_told, is_open, "{error}");
        let is_told = source.is_some_and(|source| source.is::<Away>());
        assert_eq!(is_told, is_away, "{error}");
    }
}
