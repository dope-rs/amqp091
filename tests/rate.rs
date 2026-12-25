pub mod common;

use amqp091::confirm;
use common::rabbit;
use dope::native;
use std::io;

const COUNT: u32 = 200_000;
const QUEUE: &str = "rate";

struct Fill;

#[dope_fiber::service]
impl Fill {
    async fn serve(&mut self, broker: amqp091::Broker) -> Result<(), amqp091::Error> {
        let conn = broker.connection().await?;
        let ch = conn.channel().await?;
        use amqp091::queue::Declare;
        let new = Declare {
            queue: QUEUE,
            durable: true,
            ..Default::default()
        };
        assert_eq!(ch.call(new).await?.message_count, 0);
        for i in 1..=COUNT {
            use amqp091::Publish;
            if i == COUNT {
                ch.call(confirm::Select {}).await?;
            }
            ch.publish(Publish {
                routing_key: QUEUE,
                body: &[7; 2048],
                ..Default::default()
            })
            .await?;
        }
        let q = ch
            .call(Declare {
                queue: QUEUE,
                durable: true,
                passive: true,
                ..Default::default()
            })
            .await?;
        assert_eq!(q.message_count, COUNT);
        drop(ch);
        conn.close(200, "full").await
    }
}

struct Drain<const N: u32>;

#[dope_fiber::service]
impl<const N: u32> Drain<N> {
    async fn serve(&mut self, broker: amqp091::Broker) -> Result<(), amqp091::Error> {
        use amqp091::Consume;
        let conn = broker.connection().await?;
        let mut stream = conn
            .channel()
            .await?
            .consume(Consume {
                queue: QUEUE,
                consumer_tag: "rate",
                prefetch: 1000.try_into().expect("many"),
                ..Default::default()
            })
            .await?;
        for i in 1..=COUNT {
            let d = stream.next().await?.expect("delivery");
            assert_eq!(d.body.expect("kept").len(), 2048);
            if N == 1 {
                d.acker.ack().await?;
            } else if i.is_multiple_of(N) || i == COUNT {
                d.acker.through().await?;
            }
        }
        stream.close().await?;
        conn.close(200, "empty").await
    }
}

#[test]
#[ignore = "Only the perf child consumes the prepared queue."]
fn drain() -> Result<(), amqp091::Error> {
    use std::env::var;
    let port = var("RABBIT_PORT").expect("port").parse().expect("number");
    let config = rabbit::Rabbit::config(port);
    if var("RABBIT_BATCH").is_ok() {
        config
            .serve::<native::Engine, _>(Drain::<64>)
            .expect("batch")
    } else {
        config
            .serve::<native::Engine, _>(Drain::<1>)
            .expect("consumer")
    }
}

#[test]
#[ignore = "Measure the release consumer with perf and a local RabbitMQ."]
fn rate() -> io::Result<()> {
    let node = rabbit::Rabbit::start()?.expect("broker");
    for batch in [false, true] {
        measure(&node, batch)?;
    }
    Ok(())
}

fn measure(node: &rabbit::Rabbit, batch: bool) -> io::Result<()> {
    use std::path::Path;
    let name = if batch { "batch.data" } else { "amqp.data" };
    let data = Path::new(env!("CARGO_TARGET_TMPDIR")).join(name);
    eprintln!("{name}");
    for op in ["stat", "record"] {
        use std::{env::current_exe, process::Command};
        assert_eq!(
            rabbit::Rabbit::config(node.port)
                .serve::<native::Engine, _>(Fill)
                .expect("fill"),
            Ok(())
        );
        let mut cmd = Command::new("perf");
        if batch {
            cmd.env("RABBIT_BATCH", "64");
        } else {
            cmd.env_remove("RABBIT_BATCH");
        }
        cmd.arg(op);
        if op == "stat" {
            cmd.args(["-e", "instructions:u,instructions:k,cycles"]);
        } else {
            cmd.args(["-e", "cycles:u", "-o"]).arg(&data);
        }
        let status = cmd
            .arg("--")
            .arg(current_exe()?)
            .args(["--ignored", "--exact", "drain", "--nocapture"])
            .env("RABBIT_PORT", node.port.to_string())
            .status()?;
        assert!(status.success());
    }
    Ok(())
}
