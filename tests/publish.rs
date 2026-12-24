pub mod common;
use amqp091::{basic, confirm, connection, tx, wire};
use o3::data::bytes::write;
use std::time;

fn content(m: impl wire::Frame) -> Vec<u8> {
    let mut buf = [0; 128];
    let mut out = write::Window::new(&mut buf);
    wire::Head::write(1, m, &mut out).expect("method");
    wire::Parts::write(1, &Default::default(), b"hi", wire::FRAME, &mut out).expect("body");
    let count = out.count();
    buf[..count].to_vec()
}

struct Write(Option<common::Peer>);
#[dope_fiber::service]
impl Write {
    async fn serve(&mut self, broker: amqp091::Broker) -> Result<(), amqp091::Error> {
        let app = async move {
            let c = broker.connection().await?;
            let ch = c.channel().await?;
            let m = amqp091::Publish {
                body: b"hi",
                ..Default::default()
            };
            ch.publish(m).await?;
            ch.call(confirm::Select {}).await?;
            let (a, b, d) = (ch.publish(m), ch.publish(m), ch.publish(m)).join().await;
            a?;
            b?;
            assert_eq!(d, Err(amqp091::Error::Nack));
            let must = amqp091::Publish {
                mandatory: true,
                ..m
            };
            let r = ch.publish(must).await;
            assert!(matches!(r,Err(amqp091::Error::Returned{code:312,text}) if &*text=="*****"));
            ch.publish(must).await
        };
        (app, self.0.take().expect("peer")).join().await.0
    }
}

#[test]
fn confirms() {
    let mut p = common::Peer::default();
    let raw = content(basic::Publish::default());
    p.sent(raw.clone());
    p.want(1, confirm::Select {});
    p.say(1, confirm::SelectOk {});
    p.sent(raw.repeat(3));
    p.say(
        1,
        basic::Ack {
            delivery_tag: 2,
            multiple: true,
        },
    );
    p.say(
        1,
        basic::Nack {
            delivery_tag: 3,
            ..Default::default()
        },
    );
    let must = content(basic::Publish {
        mandatory: true,
        ..Default::default()
    });
    p.sent(must.clone());
    p.bytes(content(basic::Return {
        reply_code: 312,
        reply_text: "token".into(),
        ..Default::default()
    }));
    p.sent(must);
    for id in [4, 5] {
        p.say(
            1,
            basic::Ack {
                delivery_tag: id,
                multiple: false,
            },
        );
    }
    common::Peer::run(Write(Some(p)));
}

struct Early(Option<common::Peer>, bool);

#[dope_fiber::service]
impl Early {
    async fn serve(&mut self, broker: amqp091::Broker) -> Result<(), amqp091::Error> {
        let is_apart = self.1;
        let app = async move {
            let c = broker.connection().await?;
            let ch = c.channel().await?;
            let must = amqp091::Publish {
                mandatory: true,
                body: b"hi",
                ..Default::default()
            };
            if is_apart {
                ch.publish(must).await?;
                ch.call(confirm::Select {}).await?;
                return ch.publish(must).await;
            }
            let (a, b, d) = (
                ch.publish(must),
                ch.call(confirm::Select {}),
                ch.publish(must),
            )
                .join()
                .await;
            a?;
            b?;
            d
        };
        (app, self.0.take().expect("peer")).join().await.0
    }
}

#[test]
fn early() {
    for is_apart in [true, false] {
        let mut p = common::Peer::default();
        let must = content(basic::Publish {
            mandatory: true,
            ..Default::default()
        });
        p.sent(must.clone());
        p.want(1, confirm::Select {});
        if !is_apart {
            p.sent(must.clone());
        }
        p.bytes(content(basic::Return {
            reply_code: 312,
            ..Default::default()
        }));
        p.say(1, confirm::SelectOk {});
        if is_apart {
            p.sent(must);
        }
        p.say(
            1,
            basic::Ack {
                delivery_tag: 1,
                multiple: false,
            },
        );
        common::Peer::run(Early(Some(p), is_apart));
    }
}

struct Late(Option<common::Peer>);

#[dope_fiber::service]
impl Late {
    async fn serve(&mut self, broker: amqp091::Broker) -> Result<(), amqp091::Error> {
        let app = async move {
            let c = broker.connection().await?;
            let ch = c.channel().await?;
            ch.call(confirm::Select {}).await?;
            let m = amqp091::Publish {
                body: b"hi",
                ..Default::default()
            };
            let first = ch.publish(m).timeout(time::Duration::from_millis(5)).await;
            assert!(matches!(
                first,
                Err(amqp091::Error::Unknown { why: None, .. })
            ));
            for _ in 0..70 {
                ch.publish(m).await?;
            }
            Ok(())
        };
        (app, self.0.take().expect("peer")).join().await.0
    }
}

#[test]
fn late() {
    let mut p = common::Peer::default();
    p.want(1, confirm::Select {});
    p.say(1, confirm::SelectOk {});
    let raw = content(basic::Publish::default());
    p.sent(raw.clone());
    for delivery_tag in 2..=71 {
        p.sent(raw.clone());
        if delivery_tag == 71 {
            p.say(
                1,
                basic::Nack {
                    delivery_tag: 1,
                    ..Default::default()
                },
            );
        }
        p.say(
            1,
            basic::Ack {
                delivery_tag,
                multiple: false,
            },
        );
    }
    common::Peer::run(Late(Some(p)));
}

struct Left(Option<common::Peer>, bool);

#[dope_fiber::service]
impl Left {
    async fn serve(&mut self, broker: amqp091::Broker) -> Result<(), amqp091::Error> {
        let is_tx = self.1;
        let app = async move {
            let c = broker.connection().await?;
            let ch = c.channel().await?;
            let get = async {
                let get = ch.get(basic::Get::default());
                let next = get.timeout(time::Duration::from_millis(5)).await;
                next.map(|next| next.is_some())
            };
            if is_tx {
                ch.call(tx::Select {}).await?;
                let (one, two) = (get, ch.call(tx::Commit {})).join().await;
                assert_eq!(one, Err(amqp091::Error::Late));
                two.map(drop)
            } else {
                ch.call(confirm::Select {}).await?;
                let m = amqp091::Publish {
                    body: b"hi",
                    ..Default::default()
                };
                let (one, two) = (get, ch.publish(m)).join().await;
                assert_eq!(one, Err(amqp091::Error::Late));
                two
            }
        };
        (app, self.0.take().expect("peer")).join().await.0
    }
}

/// who leaves a `get` gives its message back, and the channel lives
#[test]
fn left() {
    let back = basic::Reject {
        delivery_tag: 7,
        requeue: true,
    };
    let mut late = content(basic::GetOk {
        delivery_tag: 7,
        ..Default::default()
    });
    let rest = late.split_off(40);
    for is_tx in [false, true] {
        let mut p = common::Peer::default();
        if is_tx {
            p.want(1, tx::Select {});
            p.say(1, tx::SelectOk {});
            p.want(1, basic::Get::default());
            p.want(1, tx::Commit {});
        } else {
            p.want(1, confirm::Select {});
            p.say(1, confirm::SelectOk {});
            p.want(1, basic::Get::default());
            p.sent(content(basic::Publish::default()));
        }
        p.rest(20);
        p.bytes(late.clone());
        p.bytes(rest.clone());
        if is_tx {
            p.say(1, tx::CommitOk {});
            p.want(1, &back);
        } else {
            p.want(1, &back);
            p.say(
                1,
                basic::Ack {
                    delivery_tag: 1,
                    multiple: false,
                },
            );
        }
        common::Peer::run(Left(Some(p), is_tx));
    }
}

struct Stop(Option<common::Peer>);
#[dope_fiber::service]
impl Stop {
    async fn serve(&mut self, broker: amqp091::Broker) -> Result<(), amqp091::Error> {
        let app = async move {
            let c = broker.connection().await?;
            let ch = c.channel().await?;
            ch.call(confirm::Select {}).await?;
            ch.publish(amqp091::Publish {
                body: b"hi",
                ..Default::default()
            })
            .await
        };
        (app, self.0.take().expect("peer")).join().await.0
    }
}

#[test]
fn blocked() {
    use amqp091::channel;
    let mut p = common::Peer::default();
    p.want(1, confirm::Select {});
    p.say(
        0,
        connection::Blocked {
            reason: "token full".into(),
        },
    );
    p.say(1, channel::Flow { active: false });
    p.want(1, channel::FlowOk { active: false });
    p.say(1, confirm::SelectOk {});
    p.say(0, connection::Unblocked {});
    p.say(1, channel::Flow { active: true });
    p.want(1, channel::FlowOk { active: true });
    p.sent(content(basic::Publish::default()));
    p.say(
        1,
        basic::Ack {
            delivery_tag: 1,
            multiple: false,
        },
    );
    common::Peer::run(Stop(Some(p)));
}

struct Order(Option<common::Peer>);

#[dope_fiber::service]
impl Order {
    async fn serve(&mut self, broker: amqp091::Broker) -> Result<(), amqp091::Error> {
        let app = async move {
            let c = broker.connection().await?;
            let ch = c.channel().await?;
            let other = c.channel().await?;
            ch.call(tx::Select {}).await?;
            let m = amqp091::Publish {
                body: b"hi",
                ..Default::default()
            };
            let all = (
                ch.publish(m),
                ch.call(tx::Commit {}),
                ch.publish(m),
                ch.call(tx::Commit {}),
                other.call(tx::Select {}),
            );
            all.try_join().await.map(drop)
        };
        (app, self.0.take().expect("peer")).join().await.0
    }
}

/// a commit waits behind a publish that the broker holds up
#[test]
fn order() {
    let mut p = common::Peer::default();
    p.open(2);
    p.want(1, tx::Select {});
    p.say(
        0,
        connection::Blocked {
            reason: "disk".into(),
        },
    );
    p.say(1, tx::SelectOk {});
    p.want(2, tx::Select {});
    p.say(2, tx::SelectOk {});
    p.say(0, connection::Unblocked {});
    for _ in 0..2 {
        p.sent(content(basic::Publish::default()));
        p.want(1, tx::Commit {});
        p.say(1, tx::CommitOk {});
    }
    common::Peer::run(Order(Some(p)));
}

struct Pages(Option<common::Peer>, Vec<u8>);

#[dope_fiber::service]
impl Pages {
    async fn serve(&mut self, broker: amqp091::Broker) -> Result<(), amqp091::Error> {
        let body = &self.1;
        let app = async move {
            let c = broker.connection().await?;
            let ch = c.channel().await?;
            let (a, b) = (
                ch.publish(amqp091::Publish {
                    body,
                    ..Default::default()
                }),
                ch.call(confirm::Select {}),
            )
                .join()
                .await;
            a?;
            b?;
            Ok(())
        };
        (app, self.0.take().expect("peer")).join().await.0
    }
}

#[test]
fn pages() {
    let mut p = common::Peer::default();
    let body = vec![7; 150000];
    let mut buf = vec![0; body.len() + 256];
    let mut out = write::Window::new(&mut buf);
    wire::Head::write(1, basic::Publish::default(), &mut out).expect("publish");
    wire::Parts::write(1, &Default::default(), &body, wire::FRAME, &mut out).expect("body");
    let count = out.count();
    let bytes = &buf[..count];
    let at = common::Peer::frame(1, basic::Publish::default()).len() + 22;
    let mut frames = bytes[..at].to_vec();
    let mut free = wire::FRAME - at;
    let mut rest = body.as_slice();
    while !rest.is_empty() {
        let n = rest.len().min(free - 8);
        frames.extend([3, 0, 1]);
        frames.extend((n as u32).to_be_bytes());
        frames.extend_from_slice(&rest[..n]);
        frames.push(206);
        rest = &rest[n..];
        free = wire::FRAME;
    }
    p.sent(frames);
    p.want(1, confirm::Select {});
    p.say(1, confirm::SelectOk {});
    common::Peer::run(Pages(Some(p), body));
}
