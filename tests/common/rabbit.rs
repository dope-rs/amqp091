use std::{io, path, process};

pub const USER: &str = "feeduser";
const ROOT: &str = env!("CARGO_TARGET_TMPDIR");

pub struct Rabbit {
    pub port: u16,
    pub tls: u16,
    pub site: Site,
    server: process::Child,
    epmd: process::Child,
}

pub struct Site {
    pub home: dope_test::Dir,
    bin: path::PathBuf,
    dist: u16,
    mapper: u16,
}

fn cert(dir: &path::Path, args: &[&str]) -> io::Result<()> {
    let out = process::Command::new("openssl")
        .current_dir(dir)
        .args(args)
        .output()?;
    assert!(out.status.success(), "{out:?}");
    Ok(())
}

impl Rabbit {
    pub fn config(port: u16) -> amqp091::Config {
        use std::num::NonZeroU16;
        let mut config = amqp091::Config::new("127.0.0.1", USER, "testpass");
        config.address.port = NonZeroU16::new(port);
        config
    }

    pub fn start() -> io::Result<Option<Self>> {
        use dope_test::Server;
        use std::{
            fs::{File, write},
            os::unix::net::UnixDatagram,
            time::{Duration, Instant},
        };
        let server = path::Path::new(ROOT).join("rabbitmq-server");
        if !server.try_exists()? {
            eprintln!(
                "Ignoring RabbitMQ integration because CARGO_TARGET_TMPDIR/rabbitmq-server is absent."
            );
            return Ok(None);
        }
        let bin = server.canonicalize()?.with_file_name("");
        let home = dope_test::Dir::new(ROOT, "rabbit");
        let [port, tls, dist, mapper] = Server::free()?.map(|addr| addr.port());
        cert(
            &home,
            &[
                "req",
                "-new",
                "-x509",
                "-newkey",
                "ec",
                "-pkeyopt",
                "ec_paramgen_curve:P-256",
                "-nodes",
                "-days",
                "1",
                "-subj",
                "/CN=Test CA",
                "-keyout",
                "ca.key",
                "-out",
                "ca.pem",
            ],
        )?;
        cert(
            &home,
            &[
                "req",
                "-new",
                "-newkey",
                "ec",
                "-pkeyopt",
                "ec_paramgen_curve:P-256",
                "-nodes",
                "-subj",
                "/CN=localhost",
                "-keyout",
                "key.pem",
                "-out",
                "local.csr",
            ],
        )?;
        write(home.join("ext"), "subjectAltName=DNS:localhost\n")?;
        cert(
            &home,
            &[
                "x509",
                "-req",
                "-in",
                "local.csr",
                "-CA",
                "ca.pem",
                "-CAkey",
                "ca.key",
                "-CAcreateserial",
                "-days",
                "1",
                "-extfile",
                "ext",
                "-out",
                "cert.pem",
            ],
        )?;
        write(home.join("enabled_plugins"), b"[].\n")?;
        write(
            home.join("rabbitmq.conf"),
            format!(
                "listeners.tcp.1 = 127.0.0.1:{port}\nlisteners.ssl.1 = 127.0.0.1:{tls}\n\
             ssl_options.cacertfile = {0}/ca.pem\nssl_options.certfile = {0}/cert.pem\n\
             ssl_options.keyfile = {0}/key.pem\nssl_options.verify = verify_none\n",
                home.display()
            ),
        )?;
        let ready = home.join("ready");
        let notify = UnixDatagram::bind(&ready)?;
        notify.set_read_timeout(Some(Duration::from_secs(1)))?;
        let site = Site {
            home,
            bin,
            dist,
            mapper,
        };
        let mut launch = site.command("rabbitmq-server");
        launch
            .env("NOTIFY_SOCKET", ready)
            .env("RABBITMQ_DEFAULT_USER", USER)
            .env("RABBITMQ_DEFAULT_PASS", "testpass")
            .stdout(File::create(site.home.join("server"))?);
        let mut epmd = site
            .command("epmd")
            .args(["-port", &mapper.to_string()])
            .spawn()?;
        let server = launch.spawn().inspect_err(|_error| {
            let _ = epmd.kill();
            let _ = epmd.wait();
        })?;
        let mut node = Self {
            port,
            tls,
            site,
            server,
            epmd,
        };
        let start = Instant::now();
        let mut buf = [0; 128];
        loop {
            use std::io::ErrorKind;
            match notify.recv(&mut buf) {
                Ok(n) if buf[..n].starts_with(b"READY=1") => break,
                Ok(_) => continue,
                Err(e)
                    if e.kind() == ErrorKind::WouldBlock
                        && start.elapsed().as_secs() < 60
                        && node.server.try_wait()?.is_none() =>
                {
                    continue;
                }
                Err(e) => {
                    use std::fs::read_to_string;
                    eprintln!("{}", read_to_string(node.site.home.join("server"))?);
                    return Err(e);
                }
            }
        }
        Ok(Some(node))
    }

    pub fn ctl(&self, args: &[&str]) -> io::Result<Vec<u8>> {
        let out = self
            .site
            .command("rabbitmqctl")
            .args(["-n", "feed@localhost", "-t", "15"])
            .args(args)
            .output()?;
        if !out.status.success() {
            return Err(io::Error::other(format!("{out:?}")));
        }
        Ok(out.stdout)
    }

    pub fn count(&self, queue: &str, expected: u16) -> io::Result<()> {
        let row = format!("{queue}\t{expected}");
        let out = self.ctl(&["list_queues", "name", "messages_unacknowledged"])?;
        let rows = str::from_utf8(&out).map_err(io::Error::other)?;
        assert!(rows.lines().any(|line| line == row), "{row} in {rows}");
        Ok(())
    }
}

impl Site {
    fn command(&self, name: &str) -> process::Command {
        use std::process::Stdio;
        let Self {
            home,
            bin,
            dist,
            mapper,
        } = self;
        let root = bin.join("../../..");
        let mut cmd = if root.join("lib/ld-musl-aarch64.so.1").exists() {
            let mut sandbox = process::Command::new("bwrap");
            sandbox
                .args([
                    "--die-with-parent",
                    "--ro-bind",
                    "/",
                    "/",
                    "--dev",
                    "/dev",
                    "--proc",
                    "/proc",
                    "--tmpfs",
                    "/usr/lib",
                    "--ro-bind",
                    "/lib/ld-linux-aarch64.so.1",
                    "/usr/lib/ld-linux-aarch64.so.1",
                    "--ro-bind",
                ])
                .arg(root.join("lib/ld-musl-aarch64.so.1"))
                .arg("/usr/lib/ld-musl-aarch64.so.1")
                .arg("--ro-bind")
                .arg(root.join("opt"))
                .arg("/opt")
                .arg("--bind")
                .arg(home.as_ref())
                .arg(home.as_ref())
                .args(["--setenv", "LD_LIBRARY_PATH"])
                .arg(root.join("usr/lib"));
            let erts = path::Path::new("/opt/erlang/lib/erlang/erts-14.2.5.12/bin");
            sandbox.arg("--tmpfs").arg(erts);
            for tool in [
                "beam.smp",
                "dyn_erl",
                "epmd",
                "erl_child_setup",
                "erlexec",
                "inet_gethost",
            ] {
                sandbox
                    .arg("--ro-bind")
                    .arg(
                        root.join("opt/erlang/lib/erlang/erts-14.2.5.12/bin")
                            .join(tool),
                    )
                    .arg(erts.join(tool));
            }
            sandbox
                .args(["--symlink", "/opt/erlang/lib/erlang/bin/erl"])
                .arg(erts.join("erl"))
                .arg(bin.join(name));
            sandbox
        } else {
            process::Command::new(bin.join(name))
        };
        cmd.current_dir(home).env_clear()
                .env("PATH",format!("{}:/usr/bin:/bin",bin.display()))
                .env("LANG","C.UTF-8")
                .env("HOME",home.as_ref())
                .env("ERL_EPMD_ADDRESS","127.0.0.1")
                .env("ERL_EPMD_PORT",mapper.to_string())
                .env("ERL_AFLAGS","+S 2:2 +SDcpu 1 +SDio 1 -start_epmd false -kernel inet_dist_use_interface {127,0,0,1}")
                .env("RABBITMQ_NODENAME","feed@localhost")
                .env("RABBITMQ_DIST_PORT",dist.to_string())
                .env("RABBITMQ_BASE",home.as_ref())
                .env("RABBITMQ_MNESIA_BASE",home.join("mnesia"))
                .env("RABBITMQ_LOG_BASE",home.join("log"))
                .env("RABBITMQ_CONFIG_FILE",home.join("rabbitmq.conf"))
                .env("RABBITMQ_CONF_ENV_FILE",home.join("rabbitmq-env.conf"))
                .env("RABBITMQ_ENABLED_PLUGINS_FILE",home.join("enabled_plugins"))
                .stdin(Stdio::null());
        cmd
    }
}

impl Drop for Rabbit {
    fn drop(&mut self) {
        let running = self.server.try_wait().is_ok_and(|s| s.is_none());
        let stop = if running {
            self.ctl(&["stop"]).map(drop)
        } else {
            Ok(())
        };
        if stop.is_err() {
            let _ = self.server.kill();
        }
        let status = self.server.wait();
        let kill = self.epmd.kill();
        let end = self.epmd.wait();
        assert!(
            stop.is_ok()
                && status.is_ok_and(|s| !running || s.success())
                && kill.is_ok()
                && end.is_ok(),
            "{stop:?}"
        );
    }
}
