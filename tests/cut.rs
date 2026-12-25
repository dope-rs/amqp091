pub mod common;

use amqp091::{basic, confirm, queue, tx};
use common::rabbit;
use dope::native;
use std::{io, time};

const GATE: &str = "gate";
const WORK: &str = "work";
const KEPT: &str = "kept";
const LONG: time::Duration = time::Duration::from_secs(20);

#[derive(Clone, Copy, Debug, PartialEq)]
enum What {
    Post,
    Three,
    Bare,
    Commit,
    Take,
    Purge,
    Look,
    Count,
}

impl What {
    fn name(self) -> Option<&'static str> {
        match self {
            Self::Post | Self::Three => Some("basic.publish"),
            Self::Commit => Some("tx.commit"),
            Self::Take => Some("basic.get"),
            Self::Purge => Some("queue.purge"),
            Self::Bare | Self::Look | Self::Count => None,
        }
    }

    fn is_done(self, at: usize, found: &[u8]) -> bool {
        match self {
            Self::Take | Self::Purge => !found.contains(&b'a'),
            _ => found.contains(&b"bcd"[at]),
        }
    }
}

#[derive(Clone, Copy, Debug)]
enum Cut {
    Never,
    Up(usize),
    Down(usize),
    Hold(usize, time::Duration),
}

struct Told {
    all: Vec<Result<(), amqp091::Error>>,
    up: usize,
    down: usize,
    came: usize,
}

struct Work<'a> {
    relay: &'a dope_test::Relay,
    what: What,
    cut: Cut,
    body: &'a [u8],
}

fn post(body: &[u8]) -> amqp091::Publish<'_> {
    amqp091::Publish {
        routing_key: WORK,
        body,
        ..Default::default()
    }
}

fn get(name: &str, no_ack: bool) -> basic::Get<'_> {
    basic::Get {
        queue: name,
        no_ack,
    }
}

fn count() -> queue::Declare<'static> {
    queue::Declare {
        queue: WORK,
        passive: true,
        ..Default::default()
    }
}

#[dope_fiber::service]
impl Work<'_> {
    async fn serve(&mut self, broker: amqp091::Broker) -> Result<Told, amqp091::Error> {
        let conn = broker.connection().await?;
        let ch = conn.channel().await?;
        let _gate = ch.get(get(GATE, false)).await?.expect("gate").acker;
        match self.what {
            What::Commit => {
                ch.call(tx::Select {}).await?;
                ch.publish(post(self.body)).await?;
                ch.call(count()).await?;
            }
            What::Bare => {}
            _ => {
                ch.call(confirm::Select {}).await?;
            }
        }
        self.relay.open();
        let limit = match self.cut {
            Cut::Hold(_, limit) => limit,
            _ => LONG,
        };
        match self.cut {
            Cut::Never => {}
            Cut::Up(count) => self.relay.up(count),
            Cut::Down(count) => self.relay.down(count),
            Cut::Hold(count, _) => self.relay.hold(count),
        }
        let send = |body| ch.publish(post(body)).timeout(limit);
        let all = match self.what {
            What::Post | What::Bare => vec![send(self.body).await],
            What::Three => {
                let all = (send(b"b"), send(b"c"), send(b"d")).join().await;
                vec![all.0, all.1, all.2]
            }
            What::Commit => vec![ch.call(tx::Commit {}).timeout(limit).await.map(drop)],
            What::Take | What::Look => {
                let next = ch.get(get(WORK, self.what == What::Take));
                vec![next.timeout(limit).await.map(drop)]
            }
            What::Purge => {
                let purge = ch.call(queue::Purge { queue: WORK });
                vec![purge.timeout(limit).await.map(drop)]
            }
            What::Count => vec![ch.call(count()).timeout(limit).await.map(drop)],
        };
        let (up, down) = self.relay.counts();
        let came = self.relay.came();
        Ok(Told {
            all,
            up,
            down,
            came,
        })
    }
}

struct Judge;

#[dope_fiber::service]
impl Judge {
    async fn serve(&mut self, broker: amqp091::Broker) -> Result<Vec<u8>, amqp091::Error> {
        let conn = broker.connection().await?;
        let ch = conn.channel().await?;
        while ch.get(get(GATE, true)).await?.is_none() {}
        let mut found = Vec::new();
        while let Some(next) = ch.get(get(WORK, true)).await? {
            found.push(next.body.expect("kept")[0]);
        }
        ch.call(confirm::Select {}).await?;
        ch.publish(post(b"a")).await?;
        ch.publish(amqp091::Publish {
            routing_key: GATE,
            ..Default::default()
        })
        .await?;
        Ok(found)
    }
}

struct Ready;

#[dope_fiber::service]
impl Ready {
    async fn serve(&mut self, broker: amqp091::Broker) -> Result<(), amqp091::Error> {
        let conn = broker.connection().await?;
        let ch = conn.channel().await?;
        for name in [GATE, WORK, KEPT] {
            let new = queue::Declare {
                queue: name,
                durable: true,
                ..Default::default()
            };
            ch.call(new).await?;
        }
        ch.call(confirm::Select {}).await?;
        ch.publish(amqp091::Publish {
            routing_key: GATE,
            ..Default::default()
        })
        .await
    }
}

struct Stage {
    node: rabbit::Rabbit,
    relay: dope_test::Relay,
}

impl Stage {
    fn start() -> io::Result<Option<Self>> {
        let Some(node) = rabbit::Rabbit::start()? else {
            return Ok(None);
        };
        let config = rabbit::Rabbit::config(node.port);
        assert_eq!(
            config.serve::<native::Engine, _>(Ready).expect("worker"),
            Ok(())
        );
        assert_eq!(
            config.serve::<native::Engine, _>(Judge).expect("worker"),
            Ok(Vec::new())
        );
        let relay = dope_test::Relay::start(node.port)?;
        Ok(Some(Self { node, relay }))
    }

    fn run(&self, what: What, cut: Cut, body: &[u8]) -> (Told, Vec<bool>) {
        self.relay.open();
        let work = Work {
            relay: &self.relay,
            what,
            cut,
            body,
        };
        let told = rabbit::Rabbit::config(self.relay.port).serve::<native::Engine, _>(work);
        let told = told.expect("worker").expect("stage");
        self.relay.open();
        let found = rabbit::Rabbit::config(self.node.port).serve::<native::Engine, _>(Judge);
        let found = found.expect("worker").expect("judge");
        assert!(
            what == What::Take || what == What::Purge || found.starts_with(b"a"),
            "{what:?} {cut:?}: {found:?}"
        );
        let mut open = Vec::new();
        for (at, end) in told.all.iter().enumerate() {
            let is_done = what.is_done(at, &found);
            match end {
                Ok(()) if what.name().is_some() => assert!(is_done, "{what:?} {cut:?} {at}"),
                Ok(()) => {}
                Err(error) if error.is_away() => {
                    assert!(!is_done, "{what:?} {cut:?} {at}: {error}");
                }
                Err(amqp091::Error::Unknown { name, .. }) => {
                    assert_eq!(Some(*name), what.name(), "{what:?} {cut:?} {at}");
                    open.push(is_done);
                }
                Err(error) => panic!("{what:?} {cut:?} {at}: {error}"),
            }
        }
        (told, open)
    }
}

#[test]
fn bytes() -> io::Result<()> {
    let Some(stage) = Stage::start()? else {
        return Ok(());
    };
    for what in [
        What::Post,
        What::Three,
        What::Bare,
        What::Commit,
        What::Take,
        What::Purge,
        What::Look,
        What::Count,
    ] {
        let (told, open) = stage.run(what, Cut::Never, b"b");
        assert_eq!(open, [], "{what:?}");
        let mut seen = [0; 2];
        for cut in (0..=told.up)
            .map(Cut::Up)
            .chain((0..told.down).map(Cut::Down))
        {
            for is_done in stage.run(what, cut, b"b").1 {
                seen[usize::from(is_done)] += 1;
            }
        }
        let is_seen = seen[0] > 0 && seen[1] > 0;
        assert_eq!(is_seen, what.name().is_some(), "{what:?} {seen:?}");
    }
    Ok(())
}

#[test]
fn held() -> io::Result<()> {
    let Some(stage) = Stage::start()? else {
        return Ok(());
    };
    for what in [
        What::Post,
        What::Three,
        What::Commit,
        What::Take,
        What::Purge,
        What::Look,
        What::Count,
    ] {
        let (all, _) = stage.run(what, Cut::Never, b"b");
        for count in [0, 1, all.up - 1] {
            let mut limit = time::Duration::from_millis(10);
            let (told, open) = loop {
                let end = stage.run(what, Cut::Hold(count, limit), b"b");
                if end.0.came >= all.up {
                    break end;
                }
                limit *= 2;
            };
            let sure = told.all.iter().filter(|end| end.is_ok()).count();
            let most = what.name().map_or(0, |_name| all.all.len());
            assert_eq!(sure + open.len(), most, "{what:?} {count} of {}", all.up);
        }
        assert_eq!(stage.run(what, Cut::Hold(all.up, LONG), b"b").1, []);
    }
    Ok(())
}

#[test]
fn long() -> io::Result<()> {
    let Some(stage) = Stage::start()? else {
        return Ok(());
    };
    let body = vec![b'b'; 8 << 20];
    for what in [What::Post, What::Bare] {
        let (all, open) = stage.run(what, Cut::Never, &body);
        assert_eq!(open, []);
        let held = time::Duration::from_millis(30);
        for cut in [Cut::Up(0), Cut::Up(all.up / 9), Cut::Hold(all.up / 9, held)] {
            let (told, open) = stage.run(what, cut, &body);
            assert!(told.all[0].is_err() && open.is_empty(), "{what:?} {cut:?}");
        }
        if what == What::Post {
            let (_, open) = stage.run(what, Cut::Down(all.down - 1), &body);
            assert_eq!(open, [true]);
        }
    }
    Ok(())
}

struct Refuse;

fn is_refused(end: &Result<(), amqp091::Error>) -> bool {
    matches!(
        end,
        Err(amqp091::Error::Closed {
            code: 404,
            class: 60,
            method: 40,
            ..
        })
    )
}

#[dope_fiber::service]
impl Refuse {
    async fn serve(&mut self, broker: amqp091::Broker) -> Result<(), amqp091::Error> {
        let none = amqp091::Publish {
            exchange: "none",
            ..post(b"x")
        };
        let purge = || queue::Purge { queue: WORK };
        let conn = broker.connection().await?;
        let ch = conn.channel().await?;
        ch.call(confirm::Select {}).await?;
        let (one, two) = (ch.publish(none), ch.call(purge())).join().await;
        assert!(is_refused(&one), "{one:?}");
        assert!(is_refused(&two.map(drop)));

        let ch = conn.channel().await?;
        ch.call(confirm::Select {}).await?;
        let (one, two, three) = (ch.publish(post(b"b")), ch.publish(none), ch.call(purge()))
            .join()
            .await;
        match one {
            Ok(()) => assert!(is_refused(&two), "{two:?}"),
            Err(one) => {
                assert!(one.is_unsure(), "{one}");
                assert_eq!(two, Err(one));
            }
        }
        assert!(is_refused(&three.map(drop)));

        let ch = conn.channel().await?;
        ch.call(tx::Select {}).await?;
        ch.publish(post(b"x")).await?;
        let (one, two) = (ch.publish(none), ch.call(tx::Commit {})).join().await;
        one?;
        assert!(is_refused(&two.map(drop)));

        let ch = conn.channel().await?;
        ch.call(tx::Select {}).await?;
        use amqp091::Properties;
        let durable = Properties {
            delivery_mode: Some(2),
            ..Default::default()
        };
        let send = |body| amqp091::Publish {
            routing_key: KEPT,
            properties: durable,
            ..post(body)
        };
        for _ in 0..50 {
            let all = (
                ch.publish(send(b"c")),
                ch.call(tx::Commit {}),
                ch.publish(send(b"d")),
                ch.call(tx::Commit {}),
                ch.call(queue::Purge { queue: KEPT }),
            )
                .try_join()
                .await?;
            assert_eq!(all.4.message_count, 2);
        }
        Ok(())
    }
}

#[test]
fn refused() -> io::Result<()> {
    let Some(stage) = Stage::start()? else {
        return Ok(());
    };
    let config = rabbit::Rabbit::config(stage.node.port);
    assert_eq!(
        config.serve::<native::Engine, _>(Refuse).expect("worker"),
        Ok(())
    );
    assert_eq!(
        config.serve::<native::Engine, _>(Judge).expect("worker"),
        Ok(b"ab".to_vec())
    );
    Ok(())
}
