use amqp091::{channel, connection, wire};
use dope_test::play;
use std::{pin, task};

pub mod rabbit;

pub struct Peer {
    script: play::Script,
    pub chunk: usize,
    pub repeat: usize,
    pub spent: usize,
}

impl Default for Peer {
    fn default() -> Self {
        Self::narrow(8)
    }
}

impl Peer {
    pub fn run(
        service: impl dope_fiber::Service<Input = amqp091::Broker, Output = Result<(), amqp091::Error>>,
    ) {
        use amqp091::Config;
        use dope_test::play::Engine;
        let config = Config::new("127.0.0.1", "token", "pw");
        let result = config.serve::<Engine, _>(service);
        assert!(matches!(result, Ok(Ok(()))), "{result:?}");
    }

    pub fn frame(at: u16, m: impl wire::Frame) -> Vec<u8> {
        use amqp091::wire::Head;
        use o3::data::bytes::write::Window;
        let mut buf = [0; 4096];
        let mut out = Window::new(&mut buf);
        assert_eq!(Head::write(at, m, &mut out), Ok(()));
        let count = out.count();
        buf[..count].to_vec()
    }

    pub fn start(version: u8) -> Self {
        use dope_test::play::Net;
        let mut script = play::Script::new(&Net::new(), 1);
        script.step(b"AMQP\0\0\x09\x01", b"");
        let mut peer = Self {
            script,
            chunk: usize::MAX,
            repeat: 1,
            spent: 0,
        };
        peer.say(
            0,
            connection::Start {
                version_minor: version,
                mechanisms: b"EXTERNAL PLAIN",
                locales: b"en_US",
                ..Default::default()
            },
        );
        if version == 9 {
            peer.script.take();
        }
        peer
    }

    /// logged in, with channel 1 open, on a connection of so many channels
    pub fn narrow(channels: u16) -> Self {
        let mut p = Self::start(9);
        p.tune(channels);
        p.say(0, connection::OpenOk {});
        p.open(1);
        p
    }

    pub fn tune(&mut self, channels: u16) {
        let tune = connection::Tune {
            channel_max: channels,
            frame_max: 0,
            heartbeat: 2,
        };
        let ok = connection::TuneOk {
            channel_max: tune.channel_max,
            frame_max: 65536,
            heartbeat: tune.heartbeat,
        };
        self.say(0, tune);
        self.want(0, ok);
        self.want(0, connection::Open { virtual_host: "/" });
    }

    pub fn open(&mut self, at: u16) {
        self.want(at, channel::Open {});
        self.say(at, channel::OpenOk {});
    }

    pub fn want(&mut self, at: u16, m: impl wire::Frame) {
        self.sent(Self::frame(at, m));
    }

    pub fn sent(&mut self, bytes: Vec<u8>) {
        self.script.step(bytes, b"");
    }

    pub fn rest(&mut self, ms: u32) {
        self.script.pause(ms.into());
    }

    pub fn say(&mut self, at: u16, m: impl wire::Frame) {
        self.bytes(Self::frame(at, m));
    }

    pub fn bytes(&mut self, bytes: Vec<u8>) {
        self.script.step(b"", bytes);
    }
}

impl dope_fiber::Op for Peer {
    type Output = ();
    fn poll(self: pin::Pin<&mut Self>, turn: &mut dope_fiber::Turn<'_>) -> task::Poll<()> {
        use dope::timer::Due;
        use std::ops::ControlFlow;
        let p = self.get_mut();
        match p.script.turn::<true>(turn.now(), p.chunk) {
            ControlFlow::Break(()) if p.repeat > 1 => {
                p.repeat -= 1;
                p.script.again(2);
            }
            ControlFlow::Break(()) => return task::Poll::Ready(()),
            ControlFlow::Continue(Some(data)) => {
                assert_eq!(data[7..11], [0, 10, 0, 11]);
                let start = connection::StartOk::read(&data[11..data.len() - 1]).expect("start ok");
                assert_eq!(start.response, b"\0token\0pw");
                assert_eq!(start.mechanism, "PLAIN");
                assert!(start.client_properties.get("capabilities").is_some());
            }
            ControlFlow::Continue(None) => {}
        }
        turn.by(Due::PAST);
        task::Poll::Pending
    }
}
