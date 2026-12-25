pub mod common;

use amqp091::{basic, confirm, exchange, queue};
use common::rabbit;
use dope::native;
use dope_fiber::resource;
use std::io;

struct Feed;

#[dope_fiber::service]
impl Feed {
    async fn serve(&mut self, broker: amqp091::Broker) -> Result<(), amqp091::Error> {
        let conn = broker.connection().await?;
        let channel = conn.channel().await?;
        let source = conn.channel().await?;
        let key = "sport.1";
        source
            .call(exchange::Declare {
                exchange: "unifiedfeed",
                r#type: "direct",
                ..Default::default()
            })
            .await?;
        source.call(confirm::Select {}).await?;
        let name = channel
            .call(amqp091::queue::Declare {
                exclusive: true,
                auto_delete: true,
                ..Default::default()
            })
            .await?;
        channel
            .call(queue::Bind {
                queue: &name.queue,
                exchange: "unifiedfeed",
                routing_key: key,
                ..Default::default()
            })
            .await?;
        let mut consumer = channel
            .consume(amqp091::Consume {
                queue: &name.queue,
                consumer_tag: "uof",
                prefetch: 1000.try_into().expect("many"),
                exclusive: true,
                ..Default::default()
            })
            .await?;
        let msg = amqp091::Publish {
            exchange: "unifiedfeed",
            routing_key: key,
            mandatory: true,
            body: b"event",
            ..Default::default()
        };
        source.publish(msg).await?;
        assert!(matches!(
            source
                .publish(amqp091::Publish {
                    routing_key: "absent",
                    ..msg
                })
                .await,
            Err(amqp091::Error::Returned { code: 312, .. })
        ));
        let mut stored = Vec::new();
        while let Some(delivery) = consumer.next().await? {
            assert_eq!(delivery.routing_key, key);
            let acker = delivery.acker;
            stored.extend_from_slice(delivery.body.expect("kept"));
            acker.ack().await?;
            source
                .call(amqp091::queue::Delete {
                    queue: &name.queue,
                    ..Default::default()
                })
                .await?;
        }
        assert_eq!(stored, b"event");
        drop(consumer);
        drop(source);
        conn.close(200, "done").await
    }
}

struct Login;

struct Credit<'a>(u16, &'a rabbit::Rabbit);

#[dope_fiber::service]
impl Credit<'_> {
    async fn serve(&mut self, broker: amqp091::Broker) -> Result<(), amqp091::Error> {
        let n = self.0;
        let conn = broker.connection().await?;
        let send = conn.channel().await?;
        let queue = send
            .call(amqp091::queue::Declare {
                exclusive: true,
                ..Default::default()
            })
            .await?
            .queue;
        send.call(confirm::Select {}).await?;
        for i in 0..=n {
            send.publish(amqp091::Publish {
                routing_key: &queue,
                body: &i.to_be_bytes(),
                ..Default::default()
            })
            .await?;
        }
        let mut stream = conn
            .channel()
            .await?
            .consume(amqp091::Consume {
                queue: &queue,
                prefetch: n.try_into().expect("some"),
                ..Default::default()
            })
            .await?;
        let mut held = Vec::new();
        for i in 0..n {
            let d = stream.next().await?.expect("prefetch");
            assert_eq!(d.body.expect("kept"), i.to_be_bytes());
            assert!(!d.redelivered);
            held.push(d.acker);
        }
        assert!(matches!(
            stream
                .next()
                .timeout(std::time::Duration::from_millis(100))
                .await,
            Err(amqp091::Error::Late)
        ));
        if n > 1 {
            self.1.count(&queue, n).expect("prefetched");
        }
        held.pop().expect("last").nack(true).await?;
        let d = stream.next().await?.expect("requeue");
        assert!(d.redelivered);
        assert_eq!(d.body.expect("kept"), (n - 1).to_be_bytes());
        d.acker.nack(false).await?;
        let d = stream.next().await?.expect("next");
        assert_eq!(d.body.expect("kept"), n.to_be_bytes());
        d.acker.through().await?;
        for a in held {
            a.ack().await?;
        }
        if n > 1 {
            let q = send
                .call(amqp091::queue::Declare {
                    queue: &queue,
                    passive: true,
                    ..Default::default()
                })
                .await?;
            assert_eq!(q.message_count, 0);
            self.1.count(&queue, 0).expect("settled");
        }
        stream.close().await?;
        let deleted = send
            .call(amqp091::queue::Delete {
                queue: &queue,
                ..Default::default()
            })
            .await?;
        assert_eq!(deleted.message_count, 0);
        send.close().await
    }
}

struct Closes;

/// the broker closes the channel of a busy consumer: 406, for an `ack` that none awaits
#[dope_fiber::service]
impl Closes {
    async fn serve(&mut self, broker: amqp091::Broker) -> Result<(), amqp091::Error> {
        let conn = broker.connection().await?;
        let send = conn.channel().await?;
        let new = || amqp091::queue::Declare {
            exclusive: true,
            ..Default::default()
        };
        let busy = send.call(new()).await?.queue;
        let calm = send.call(new()).await?.queue;
        let post = |queue, body| amqp091::Publish {
            routing_key: queue,
            body,
            ..Default::default()
        };
        for _ in 0..20_000 {
            send.publish(post(&busy, b"busy")).await?;
        }
        send.call(confirm::Select {}).await?;
        send.publish(post(&busy, b"busy")).await?;
        let all = |queue| amqp091::Consume {
            queue,
            prefetch: 20_000.try_into().expect("many"),
            longest: 4,
            ..Default::default()
        };
        for _ in 0..5 {
            let ch = conn.channel().await?;
            let get = basic::Get {
                queue: &busy,
                no_ack: false,
            };
            let old = ch.get(get).await?.expect("first").acker;
            ch.call(basic::Recover { requeue: true }).await?;
            let mut c = ch.consume(all(&busy)).await?;
            c.next().await?.expect("busy");
            old.ack().await?;
            let end = loop {
                match c.next().await {
                    Ok(_) => {}
                    Err(end) => break end,
                }
            };
            assert_eq!(end, amqp091::Fault::Closed(406).into());
            let mut c = conn.channel().await?.consume(all(&calm)).await?;
            send.publish(post(&calm, b"calm")).await?;
            let d = c.next().await?.expect("calm");
            assert_eq!(d.body, Ok(&b"calm"[..]));
            d.acker.ack().await?;
            c.close().await?;
        }
        Ok(())
    }
}

struct Back;

/// a `get` that is left gives its message back; a long one comes without its body
#[dope_fiber::service]
impl Back {
    async fn serve(&mut self, broker: amqp091::Broker) -> Result<(), amqp091::Error> {
        let conn = broker.connection().await?;
        let ch = conn.channel().await?;
        let new = amqp091::queue::Declare {
            exclusive: true,
            ..Default::default()
        };
        let queue = ch.call(new).await?.queue;
        ch.call(confirm::Select {}).await?;
        fn post<'a>(queue: &'a str, body: &'a [u8]) -> amqp091::Publish<'a> {
            amqp091::Publish {
                routing_key: queue,
                body,
                ..Default::default()
            }
        }
        let get = || basic::Get {
            queue: &queue,
            no_ack: false,
        };
        ch.publish(post(&queue, b"one")).await?;
        let mut left = 0;
        for i in 0..300 {
            match ch
                .get(get())
                .timeout(std::time::Duration::from_micros(i * 5))
                .await
            {
                Ok(Some(d)) => d.acker.nack(true).await?,
                Ok(None) => {}
                Err(end) => {
                    assert_eq!(end, amqp091::Error::Late);
                    left += 1;
                }
            }
        }
        assert!(left > 0);
        let d = ch.get(get()).await?.expect("given back");
        assert!(d.redelivered);
        d.acker.ack().await?;
        for size in [10, 200_000, 10] {
            let body = vec![7; size];
            ch.publish(post(&queue, &body)).await?;
        }
        let all = amqp091::Consume {
            queue: &queue,
            longest: 100,
            ..Default::default()
        };
        let mut c = conn.channel().await?.consume(all).await?;
        use amqp091::Long;
        for size in [Ok(10), Err(Long(200_000)), Ok(10)] {
            let d = c.next().await?.expect("message");
            assert_eq!(d.body.map(<[u8]>::len), size);
            d.acker.reject(false).await?;
        }
        c.close().await?;
        assert!(ch.get(get()).await?.is_none());
        Ok(())
    }
}

struct Large;

#[dope_fiber::service]
impl Large {
    async fn serve(&mut self, broker: amqp091::Broker) -> Result<(), amqp091::Error> {
        let conn = broker.connection().await?;
        let ch = conn.channel().await?;
        let queue = ch
            .call(amqp091::queue::Declare {
                queue: "large",
                durable: true,
                ..Default::default()
            })
            .await?
            .queue;
        let other = conn.channel().await?;
        assert!(matches!(
            other
                .call(amqp091::queue::Declare {
                    queue: &queue,
                    durable: true,
                    auto_delete: true,
                    ..Default::default()
                })
                .await,
            Err(amqp091::Error::Closed { code: 406, .. })
        ));
        let body: Vec<_> = (0..5 * 1024 * 1024).map(|i| (i % 251) as u8).collect();
        ch.publish(amqp091::Publish {
            routing_key: &queue,
            body: &body,
            ..Default::default()
        })
        .await?;
        let d = ch
            .get(basic::Get {
                queue: &queue,
                no_ack: false,
            })
            .await?
            .expect("5 MiB");
        assert_eq!(body, d.body.expect("5 MiB"));
        d.acker.ack().await?;
        ch.close().await
    }
}

struct Idle;

struct Block<'a>(&'a rabbit::Rabbit);

#[dope_fiber::service]
impl Block<'_> {
    async fn serve(&mut self, broker: amqp091::Broker) -> Result<(), amqp091::Error> {
        let node = self.0;
        let conn = broker.connection().await?;
        let ch = conn.channel().await?;
        let queue = ch
            .call(amqp091::queue::Declare {
                exclusive: true,
                ..Default::default()
            })
            .await?
            .queue;
        let msg = amqp091::Publish {
            routing_key: &queue,
            body: b"test",
            ..Default::default()
        };
        ch.publish(msg).await?;
        ch.call(queue::Purge { queue: &queue }).await?;
        node.ctl(&["set_vm_memory_high_watermark", "0"])
            .expect("alarm");
        dope_fiber::time::sleep(std::time::Duration::from_millis(1)).await;
        let mut count = 0;
        {
            use dope_fiber::several::Group;
            use std::pin::Pin;
            let mut group = Group::<_, 1>::default();
            let mut send = Pin::new(&mut group);
            loop {
                use dope_fiber::{Op, several::Either};
                send.as_mut()
                    .vacant()
                    .expect("idle")
                    .insert(ch.publish(msg));
                count += 1;
                let timer = dope_fiber::time::sleep(std::time::Duration::from_millis(500));
                match send.as_mut().next().select(timer).await {
                    Either::Left(done) => done.expect("publish")?,
                    Either::Right(()) => break,
                }
            }
            node.ctl(&["set_vm_memory_high_watermark", "0.4"])
                .expect("reset");
            send.as_mut().next().await.expect("blocked publish")?;
        }
        assert_eq!(
            ch.call(queue::Purge { queue: &queue }).await?.message_count,
            count
        );
        drop(ch);
        conn.close(200, "done").await
    }
}

struct Loss<'a>(&'a rabbit::Rabbit);

#[dope_fiber::service]
impl Loss<'_> {
    async fn serve(&mut self, broker: amqp091::Broker) -> Result<(), amqp091::Error> {
        use dope_fiber::Op;
        let node = self.0;
        let queue = "durable";
        let conn = broker.connection().await?;
        let ch = conn.channel().await?;
        ch.call(amqp091::queue::Declare {
            queue,
            durable: true,
            ..Default::default()
        })
        .await?;
        ch.call(confirm::Select {}).await?;
        for i in 0..3 {
            ch.publish(amqp091::Publish {
                routing_key: queue,
                body: &[i],
                ..Default::default()
            })
            .await?;
        }
        let mut c = ch
            .consume(amqp091::Consume {
                queue,
                ..Default::default()
            })
            .await?;
        let d = c.next().await?.expect("first");
        assert_eq!(d.body.expect("kept"), [0]);
        d.acker.ack().await?;
        let ack = c.next().await?.expect("second").acker;
        assert_eq!(c.next().await?.expect("third").body, Ok(&[2][..]));
        let check = conn.channel().await?;
        node.ctl(&["close_all_connections", "test"]).expect("close");
        let closed = amqp091::Fault::Closed(320);
        assert!(matches!(c.next().await,Err(amqp091::Error::Fault(f)) if f==closed));
        assert_eq!(ack.ack().await, Err(amqp091::Error::Fault(closed)));
        drop((c, check));
        drop(conn);
        let fresh = broker
            .connection()
            .timeout(std::time::Duration::from_secs(1))
            .await?;
        let ch = fresh.channel().await?;
        for i in 1..3 {
            let d = ch
                .get(basic::Get {
                    queue,
                    no_ack: false,
                })
                .await?
                .expect("lost");
            assert!(d.redelivered);
            assert_eq!(d.body.expect("kept"), [i]);
            d.acker.ack().await?;
        }
        assert!(
            ch.get(basic::Get {
                queue,
                no_ack: false
            })
            .await?
            .is_none()
        );
        ch.call(amqp091::queue::Delete {
            queue,
            ..Default::default()
        })
        .await?;
        drop(ch);
        fresh.close(200, "done").await
    }
}

#[dope_fiber::service]
impl Idle {
    async fn serve(&mut self, broker: amqp091::Broker) -> Result<(), amqp091::Error> {
        let conn = broker.connection().await?;
        dope_fiber::time::sleep(std::time::Duration::from_secs(5)).await;
        conn.close(200, "ok").await
    }
}

#[dope_fiber::service]
impl Login {
    async fn serve(
        &mut self,
        broker: resource::Over<amqp091::Broker, dope_tls::Rustls>,
    ) -> Result<(), amqp091::Error> {
        broker.connection().await?.close(200, "ok").await
    }
}

struct Refused<'a>(&'a rabbit::Rabbit);

impl Refused<'_> {
    fn code(end: Result<amqp091::Connection, amqp091::Error>) -> u16 {
        match end {
            Err(amqp091::Error::Fault(amqp091::Fault::Denied(amqp091::Error::Closed {
                code,
                ..
            }))) => *code,
            Err(error) => panic!("{error}"),
            Ok(_) => 0,
        }
    }

    fn password(&self, text: &str) {
        let change = ["change_password", rabbit::USER, text];
        self.0.ctl(&change).expect("password");
    }
}

#[dope_fiber::service]
impl Refused<'_> {
    async fn serve(&mut self, broker: amqp091::Broker) -> Result<(), amqp091::Error> {
        assert_eq!(Self::code(broker.connection().await), 403);
        self.password("other");
        let mut codes = Vec::new();
        while codes.last() != Some(&530) && codes.len() < 4 {
            codes.push(Self::code(broker.connection().await));
        }
        assert_eq!(codes.last(), Some(&530), "{codes:?}");
        self.password("testpass");
        Ok(())
    }
}

#[test]
fn real() -> io::Result<()> {
    use std::{env::current_exe, process::Command};
    let Some(node) = rabbit::Rabbit::start()? else {
        return Ok(());
    };
    let mut c = rabbit::Rabbit::config(node.port);
    assert_eq!(c.serve::<native::Engine, _>(Feed).expect("feed"), Ok(()));
    assert_eq!(
        c.serve::<native::Engine, _>(Block(&node)).expect("alarm"),
        Ok(())
    );
    assert_eq!(c.serve::<native::Engine, _>(Large).expect("large"), Ok(()));
    assert_eq!(
        c.serve::<native::Engine, _>(Closes).expect("closes"),
        Ok(())
    );
    assert_eq!(c.serve::<native::Engine, _>(Back).expect("back"), Ok(()));
    assert_eq!(
        c.serve::<native::Engine, _>(Loss(&node)).expect("loss"),
        Ok(())
    );
    for n in [1, 100] {
        assert_eq!(
            c.serve::<native::Engine, _>(Credit(n, &node))
                .expect("credit"),
            Ok(())
        );
    }
    c.heartbeat = std::time::Duration::from_secs(1);
    assert_eq!(c.serve::<native::Engine, _>(Idle).expect("idle"), Ok(()));
    let mut other = rabbit::Rabbit::config(node.port);
    other.address.login.password = "other".to_string().into();
    other.address.vhost = "missing".into();
    assert_eq!(
        other
            .serve::<native::Engine, _>(Refused(&node))
            .expect("refused"),
        Ok(())
    );
    let out = Command::new(current_exe()?)
        .args(["--ignored", "--exact", "denied", "--nocapture"])
        .env("RABBIT_PORT", node.port.to_string())
        .output()?;
    assert!(out.status.success(), "{out:?}");
    let log = String::from_utf8(out.stderr).expect("log");
    assert!(
        log.contains("403: ACCESS_REFUSED")
            && log.contains("/missing/********")
            && !log.contains(rabbit::USER),
        "{log}"
    );
    let mut c = rabbit::Rabbit::config(node.tls);
    c.secure = true;
    c.ca = Some(node.site.home.join("ca.pem"));
    c.address.host = "localhost".into();
    assert_eq!(c.serve::<native::Engine, _>(Login).expect("tls"), Ok(()));
    c.address.host = "127.0.0.1".into();
    let bad = c.serve::<native::Engine, _>(Login).expect("bad tls");
    assert!(
        matches!(&bad, Err(amqp091::Error::Fault(amqp091::Fault::Tls(e))) if e.to_string().contains("another name")),
        "{bad:?}"
    );
    Ok(())
}

#[test]
#[ignore = "The real broker test captures this process's login diagnostics."]
fn denied() {
    use std::env::var;
    let port = var("RABBIT_PORT").expect("port").parse().expect("number");
    let mut c = rabbit::Rabbit::config(port);
    c.address.login.password = "wrong".to_string().into();
    let bad = c.serve::<native::Engine, _>(Login).expect("password");
    assert!(
        matches!(&bad, Err(amqp091::Error::Fault(amqp091::Fault::Denied(amqp091::Error::Closed{code:403,text,..})))
        if text.contains("ACCESS_REFUSED") && !text.contains(rabbit::USER)),
        "{bad:?}"
    );
    c = rabbit::Rabbit::config(port);
    c.address.vhost = format!("/missing/{}", rabbit::USER);
    let bad = c.serve::<native::Engine, _>(Login).expect("vhost");
    assert!(
        matches!(&bad, Err(amqp091::Error::Fault(amqp091::Fault::Denied(amqp091::Error::Closed{code:530,text,..})))
        if text.contains("/missing/********") && !text.contains(rabbit::USER)),
        "{bad:?}"
    );
}
