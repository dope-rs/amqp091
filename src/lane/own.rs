use crate::invalid;

pub struct Own {
    pub(super) tls: Option<dope_tls::Client>,
    pub(super) hello: zeroize::Zeroizing<Vec<u8>>,
    pub(super) vhost: String,
    pub(super) beat: u16,
    user: String,
    denied: Option<&'static crate::Error>,
}

impl Own {
    pub(crate) fn new(c: &crate::Config) -> Result<Self, invalid::Config> {
        let beat = u16::try_from(c.heartbeat.as_secs())
            .map_err(|_range| invalid::Config::Beat(c.heartbeat))?;
        if c.heartbeat.subsec_nanos() != 0 {
            return Err(invalid::Config::Beat(c.heartbeat));
        }
        Ok(Self {
            tls: c.tls.clone(),
            hello: hello(c).map_err(invalid::Config::Login)?,
            vhost: c.address.vhost.clone(),
            beat,
            user: c.address.login.user.clone(),
            denied: None,
        })
    }

    pub(super) fn deny(&mut self, reason: crate::Error) -> crate::Fault {
        let told = match self.denied {
            Some(last) if *last == reason => last,
            _ => self.denied.insert(Box::leak(Box::new(reason))),
        };
        crate::Fault::Denied(told)
    }

    /// a text of the broker for people, with the login name as `*`
    pub(super) fn told(&self, text: crate::Text<'_>) -> Box<str> {
        let mut text = text.as_bytes().to_vec();
        let key = self.user.as_bytes();
        if !key.is_empty() {
            let mut end = 0;
            for i in 0..text.len() {
                if text[i..].starts_with(key) {
                    end = i + key.len();
                }
                if i < end {
                    text[i] = b'*';
                }
            }
        }
        String::from_utf8_lossy(&text).into()
    }
}

fn hello(c: &crate::Config) -> Result<zeroize::Zeroizing<Vec<u8>>, crate::Error> {
    use crate::{
        Table, Value,
        connection::StartOk,
        wire::{FRAME, Head},
    };
    use o3::data::bytes::write::Window;
    let login = &c.address.login;
    if login.user.contains('\0') || login.password.contains('\0') {
        return Err(crate::Error::Broken("NUL in PLAIN credentials"));
    }
    let caps = [
        "publisher_confirms",
        "consumer_cancel_notify",
        "basic.nack",
        "connection.blocked",
        "authentication_failure_close",
        "exchange_exchange_bindings",
    ]
    .map(|k| (k, Value::Bool(true)));
    let caps = Table::from(caps.as_slice());
    let version = env!("CARGO_PKG_VERSION").as_bytes();
    let mut props = vec![
        ("product", Value::Text(b"dope-amqp091")),
        ("version", Value::Text(version)),
        ("platform", Value::Text(b"Rust")),
        ("capabilities", Value::Table(caps)),
    ];
    if let Some(name) = &c.name {
        props.push(("connection_name", Value::Text(name.as_bytes())));
    }
    props.extend(
        c.properties
            .iter()
            .map(|(k, v)| (k.as_str(), Value::Text(v.as_bytes()))),
    );
    let response = zeroize::Zeroizing::new(
        [
            b"\0".as_slice(),
            login.user.as_bytes(),
            b"\0",
            login.password.as_bytes(),
        ]
        .concat(),
    );
    let mut buf = zeroize::Zeroizing::new(vec![0; FRAME]);
    let mut out = Window::new(&mut buf);
    let start = StartOk {
        client_properties: props.as_slice().into(),
        mechanism: "PLAIN",
        response: &response,
        locale: "en_US",
    };
    Head::write(0, start, &mut out)?;
    let count = out.count();
    buf.truncate(count);
    Ok(buf)
}
