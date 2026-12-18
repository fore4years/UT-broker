use std::sync::Arc;
use tokio::net::TcpSocket;

enum ConnectionModel {
    Short,
    Long
}

struct Connection {
    conn: Arc<TcpSocket>,

    model: ConnectionModel
}