use tokio::io::AsyncReadExt;
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio::task::JoinHandle;

use crate::connection::{now_ms, ConnectionModel};
use crate::manager::ConnectionManager;

pub async fn start_egress(
    addr: &str,
    egress_mgr: ConnectionManager,
    mut shutdown: watch::Receiver<bool>,
) -> anyhow::Result<JoinHandle<()>> {
    let listener = TcpListener::bind(addr).await?;

    let handle = tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = shutdown.changed() => {
                    if *shutdown.borrow() {
                        println!("出口监听收到关闭信号");
                        break;
                    }
                }
                res = listener.accept() => {
                    let (stream, peer_addr) = match res {
                        Ok(v) => v,
                        Err(e) => {
                            eprintln!("出口 accept 错误: {}", e);
                            continue;
                        }
                    };
                    println!("出口新连接, IP = {}", peer_addr);

                    let mgr_clone = egress_mgr.clone();
                    let mut conn_shutdown = shutdown.clone();

                    tokio::spawn(async move {
                        handle_egress_conn(stream, mgr_clone, &mut conn_shutdown).await;
                    });
                }
            }
        }
    });

    Ok(handle)
}

async fn handle_egress_conn(
    stream: tokio::net::TcpStream,
    mgr: ConnectionManager,
    shutdown: &mut watch::Receiver<bool>,
) {
    let mode = ConnectionModel::Long;
    let Some((conn_id, mut read)) = mgr.register(stream, mode).await else {
        return;
    };
    let Some(conn) = mgr.get(conn_id).await else {
        return;
    };

    let mut buf = [0u8; 1024];
    loop {
        tokio::select! {
            _ = shutdown.changed() => {
                if *shutdown.borrow() {
                    println!("出口连接 {} 收到关闭信号", conn_id);
                    break;
                }
            }
            res = read.read(&mut buf) => {
                match res {
                    Ok(0) => break,
                    Ok(_n) => {
                        conn.touch(now_ms());
                    }
                    Err(_) => break,
                }
            }
        }
    }

    mgr.remove(conn_id).await;
}