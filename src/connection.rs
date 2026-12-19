use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::UNIX_EPOCH;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::sync::Mutex;

pub enum ConnectionModel {
    Short,
    Long
}

pub struct Connection {
    pub mode: ConnectionModel,

    pub id: u64,

    pub closed: AtomicBool,

    pub peer_addr: SocketAddr,

    pub last_alive_time: AtomicU64,

    pub writer: Mutex<OwnedWriteHalf>
}

impl Connection{

    pub fn new(id: u64, stream: TcpStream, mode: ConnectionModel) -> (Self, OwnedReadHalf) {
        let peer_addr = stream.peer_addr().unwrap_or_else(|_| "0.0.0.0".parse().unwrap());
        let (read_half, write_half) = stream.into_split();

        let conn = Connection {
            id,
            closed: AtomicBool::new(false),
            peer_addr,
            mode,
            last_alive_time: AtomicU64::new(now_ms()),
            writer: Mutex::new(write_half)
        };

        (conn, read_half)
    }

    pub fn mark_close(&self) -> bool {
        !self.closed.swap(true, Ordering::AcqRel)
    }
    pub fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    pub async fn send_frame(&self, data: &[u8]) -> anyhow::Result<()> {
        let mut w = self.writer.lock().await;
        w.write_all(data).await?;
        w.flush().await?;
        Ok(())
    }

    pub fn touch(&self, now_ms: u64) {
        self.last_alive_time.store(now_ms, Ordering::Relaxed);
    }
}

pub fn now_ms() -> u64 {
    std::time::SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis() as u64
}