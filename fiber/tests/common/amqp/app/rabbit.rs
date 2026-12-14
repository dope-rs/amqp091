use std::process::{Command, Output};
use std::{io, net, string};

pub struct Broker(String);

#[derive(Debug)]
pub enum Error {
    Docker(io::Error),
    Failed(Output),
    Text(string::FromUtf8Error),
    Port(net::AddrParseError),
}

fn client() -> Command {
    let mut cmd = Command::new("docker");
    cmd.args(["--host", "unix:///var/run/docker.sock"]);
    cmd
}

fn docker(args: &[&str]) -> Result<String, Error> {
    let output = client().args(args).output().map_err(Error::Docker)?;
    if !output.status.success() {
        return Err(Error::Failed(output));
    }
    String::from_utf8(output.stdout).map_err(Error::Text)
}

impl Broker {
    pub fn start() -> Result<(Self, net::SocketAddr), Error> {
        let id = docker(&[
            "create",
            "--user=rabbitmq",
            "--pull=never",
            "--publish",
            "127.0.0.1::5672",
            "--env",
            "ERL_FLAGS=+S 2:2",
            "rabbitmq:3-alpine",
        ])?;
        let broker = Self(id);
        let id = broker.0.trim();
        docker(&["start", id])?;
        if let Err(error) = docker(&[
            "exec",
            id,
            "rabbitmqctl",
            "wait",
            "--pid",
            "1",
            "--timeout",
            "60",
        ]) {
            let logs = client().args(["logs", "--tail", "40", id]).output();
            eprintln!("RabbitMQ startup {logs:?}");
            return Err(error);
        }
        let addr = docker(&["port", id, "5672/tcp"])?;
        Ok((broker, addr.trim().parse().map_err(Error::Port)?))
    }

    pub fn disconnect(&self) -> Result<(), Error> {
        docker(&[
            "exec",
            self.0.trim(),
            "rabbitmqctl",
            "close_all_connections",
            "amqp091-document-consumer-recovery",
        ])?;
        Ok(())
    }
}

impl Drop for Broker {
    fn drop(&mut self) {
        let result = docker(&["rm", "--force", "--volumes", self.0.trim()]);
        assert!(result.is_ok(), "remove test broker {result:?}");
    }
}
