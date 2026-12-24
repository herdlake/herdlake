//! A TCP forwarder in front of PostgreSQL that counts round trips, and can
//! put the server far away or break its connections.

use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::{Shutdown, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::time::{Duration, Instant};

use anyhow::{Context, Result};

/// Forwards connections to a PostgreSQL URL. A round trip is counted each
/// time a client sends after the server's last answer.
pub struct PgTap {
    /// The URL that goes through the tap.
    pub url: String,
    trips: Arc<AtomicU64>,
    /// The client side of every open connection.
    open: Arc<Mutex<HashMap<u64, TcpStream>>>,
}

impl PgTap {
    /// `url` is `postgresql://user:password@host:port/db`.
    pub fn start(url: &str) -> Result<Self> {
        Self::with_delay(url, Duration::ZERO)
    }

    /// Like [`PgTap::start`], with a server `rtt` away: half of it is added
    /// each way. What is sent together stays together, so pipelined
    /// messages pay it once.
    pub fn with_delay(url: &str, rtt: Duration) -> Result<Self> {
        let (head, rest) = url.split_once('@').context("a URL with credentials")?;
        let (target, db) = rest.split_once('/').context("a URL with a database")?;
        let listener = TcpListener::bind("127.0.0.1:0")?;
        let tapped = format!("{head}@{}/{db}", listener.local_addr()?);
        let trips = Arc::new(AtomicU64::new(0));
        let open = Arc::new(Mutex::new(HashMap::new()));
        let (target, count, conns) = (target.to_owned(), trips.clone(), open.clone());
        std::thread::spawn(move || {
            for (id, client) in (0u64..).zip(listener.incoming().flatten()) {
                let Ok(server) = TcpStream::connect(&target) else {
                    continue;
                };
                let _ = client.set_nodelay(true);
                let _ = server.set_nodelay(true);
                let asked = Arc::new(AtomicBool::new(false));
                let (Ok(c), Ok(s), Ok(kept)) =
                    (client.try_clone(), server.try_clone(), client.try_clone())
                else {
                    continue;
                };
                conns.lock().unwrap().insert(id, kept);
                let (count, flag, conns) = (count.clone(), asked.clone(), conns.clone());
                std::thread::spawn(move || {
                    pump(client, server, rtt / 2, || {
                        if !flag.swap(true, Ordering::SeqCst) {
                            count.fetch_add(1, Ordering::SeqCst);
                        }
                    });
                    conns.lock().unwrap().remove(&id);
                });
                std::thread::spawn(move || {
                    pump(s, c, rtt / 2, || asked.store(false, Ordering::SeqCst))
                });
            }
        });
        Ok(Self {
            url: tapped,
            trips,
            open,
        })
    }

    pub fn trips(&self) -> u64 {
        self.trips.load(Ordering::SeqCst)
    }

    /// Connections open now.
    pub fn connections(&self) -> usize {
        self.open.lock().unwrap().len()
    }

    /// Breaks every open connection; new ones are accepted.
    pub fn cut(&self) {
        for c in self.open.lock().unwrap().values() {
            let _ = c.shutdown(Shutdown::Both);
        }
    }
}

/// Copies `from` to `to`, each piece `delay` after it arrived.
fn pump(mut from: TcpStream, mut to: TcpStream, delay: Duration, mut seen: impl FnMut()) {
    let (tx, rx) = mpsc::channel::<(Instant, Vec<u8>)>();
    let Ok(source) = from.try_clone() else {
        return;
    };
    let writer = std::thread::spawn(move || {
        for (due, piece) in rx {
            std::thread::sleep(due.saturating_duration_since(Instant::now()));
            if to.write_all(&piece).is_err() {
                break;
            }
        }
        let _ = to.shutdown(Shutdown::Both);
        let _ = source.shutdown(Shutdown::Both);
    });
    let mut buf = vec![0; 1 << 16];
    while let Ok(n) = from.read(&mut buf) {
        if n == 0 {
            break;
        }
        seen();
        if tx
            .send((Instant::now() + delay, buf[..n].to_vec()))
            .is_err()
        {
            break;
        }
    }
    drop(tx);
    let _ = writer.join();
}
