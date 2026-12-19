use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::net::tcp::OwnedReadHalf;
use tokio::net::TcpStream;
use tokio::sync::{mpsc, oneshot};
use crate::connection::{Connection, ConnectionModel};

pub type ConnId = u64;

// 发送给管理器的命令
pub enum Command {
    Registry {
        stream: TcpStream,
        mode: ConnectionModel,
        reply: oneshot::Sender<(ConnId, OwnedReadHalf)>,
    },

    Remove{
        id: ConnId
    },

    Get{
        id: ConnId,
        reply: oneshot::Sender<Option<Arc<Connection>>>
    },

    Count {
        reply: oneshot::Sender<usize>,
    },

    Broadcast {
      data: Vec<u8>,
    },

    List {
        reply: oneshot::Sender<Vec<(ConnId, SocketAddr)>>
    },

    ShutdownAll
}

#[derive(Clone)]
pub struct ConnectionManager {
    tx: mpsc::Sender<Command>,
}

impl ConnectionManager {
    pub fn start() -> Self {
        let (tx, mut rx) = mpsc::channel::<Command>(1024);

        tokio::spawn(async move {
            let mut conns: HashMap<ConnId, Arc<Connection>> = HashMap::new();
            let mut next_id: ConnId = 1;

            while let Some(cmd) = rx.recv().await {
                match cmd {
                    Command::Registry { stream, mode, reply } => {
                        let id = next_id;
                        next_id += 1;
                        let (conn, read_half) = Connection::new(id, stream, mode);
                        conns.insert(id, Arc::new(conn));
                        let _ = reply.send((id, read_half));
                    }
                    Command::Remove { id } => {
                        if let Some(conn) = conns.remove(&id) {
                            conn.mark_close();
                        }

                    }
                    Command::Get { id, reply } => {
                        let _ = reply.send(conns.get(&id).cloned());
                    }
                    Command::Count { reply } => {
                        let _ = reply.send(conns.len());
                    }
                    Command::ShutdownAll => {
                        for (_, conn) in conns.drain() {
                            conn.mark_close();
                        }
                    },
                    Command::Broadcast { data } => {
                        for (_, conn) in &conns {
                            if let Err(e) = conn.send_frame(&data).await {
                                eprintln!("广播到 {} 失败: {}", conn.id, e);
                                conn.mark_close();
                            }
                        }
                    }
                    Command::List { reply } => {
                        let list: Vec<_> = conns.iter().map(|(&id, c)| (id, c.peer_addr)).collect();
                        let _ = reply.send(list);
                    }
                }
            }
        });

        Self{tx}
    }

    pub async fn broadcast(&self, data: Vec<u8>) {
        let _ = self.tx.send(Command::Broadcast { data }).await;
    }

    pub async fn register(&self, stream: TcpStream, mode: ConnectionModel) -> Option<(ConnId, OwnedReadHalf)> {
        let (reply_tx, reply_rx) = oneshot::channel();
        self.tx
            .send(Command::Registry {stream, mode, reply: reply_tx})
            .await
            .ok()?;
        reply_rx.await.ok()
    }

    pub async fn remove(&self, id: ConnId) {
        let _ = self.tx.send(Command::Remove {id}).await;
    }

    pub async fn get(&self, id:ConnId) -> Option<Arc<Connection>> {
        let (reply_tx, reply_rx) = oneshot::channel();
        self.tx.send(Command::Get {id, reply: reply_tx}).await.ok()?;
        reply_rx.await.ok()?
    }

    pub async fn count(&self) -> usize {
        let (reply_tx, reply_rx) = oneshot::channel();
        if self.tx.send(Command::Count {reply: reply_tx}).await.is_err() {
            return 0;
        }
        reply_rx.await.unwrap_or(0)

    }

    pub async fn shutdown(&self) {
        let _ = self.tx.send(Command::ShutdownAll).await;
    }

    pub async fn list(&self) -> Vec<(ConnId, SocketAddr)> {
        let (tx, rx) = oneshot::channel();
        if self.tx.send(Command::List { reply: tx }).await.is_err() {
            return vec![];
        }
        rx.await.unwrap_or_default()
    }
}