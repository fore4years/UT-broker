use tokio::io::AsyncReadExt;
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio::task::JoinHandle;

use crate::connection::{now_ms, ConnectionModel};
use crate::frame::{read_frame, FrameConfig};
use crate::manager::ConnectionManager;
use crate::router::Route;

pub async fn start_ingress(
    addr: &str,
    ingress_mgr: ConnectionManager,
    egress_mgr: ConnectionManager,
    router: Route,
    frame_cfg: Option<FrameConfig>,
    mut shutdown: watch::Receiver<bool>,
) -> anyhow::Result<JoinHandle<()>> {
    let listener = TcpListener::bind(addr).await?;

    let handle = tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = shutdown.changed() => {
                    if *shutdown.borrow() {
                        println!("入口监听收到关闭信号");
                        break;
                    }
                }
                res = listener.accept() => {
                    let (stream, peer_addr) = match res {
                        Ok(v) => v,
                        Err(e) => {
                            eprintln!("入口 accept 错误: {}", e);
                            continue;
                        }
                    };
                    println!("发现新连接, IP = {}", peer_addr);

                    let ingress_clone = ingress_mgr.clone();
                    let egress_clone = egress_mgr.clone();
                    let router_clone = router.clone();
                    let cfg = frame_cfg.clone();
                    let mut conn_shutdown = shutdown.clone();

                    tokio::spawn(async move {
                        handle_ingress_conn(
                            stream,
                            ingress_clone,
                            egress_clone,
                            router_clone,
                            cfg,
                            &mut conn_shutdown,
                        ).await;
                    });
                }
            }
        }
    });

    Ok(handle)
}

async fn handle_ingress_conn(
    stream: tokio::net::TcpStream,
    ingress_mgr: ConnectionManager,
    egress_mgr: ConnectionManager,
    router: Route,
    cfg: Option<FrameConfig>,
    shutdown: &mut watch::Receiver<bool>,
) {
    let mode = ConnectionModel::Long;
    let Some((conn_id, mut reader)) = ingress_mgr.register(stream, mode).await else {
        return;
    };
    let Some(conn) = ingress_mgr.get(conn_id).await else {
        return;
    };

    match cfg {
        None => {
            let mut buf = [0u8; 8192];
            loop {
                tokio::select! {
                    _ = shutdown.changed() => {
                        if *shutdown.borrow() {
                            println!("入口连接 {} 收到关闭信号", conn_id);
                            break;
                        }
                    }
                    res = reader.read(&mut buf) => {
                        match res {
                            Ok(0) => break,
                            Ok(n) => {
                                conn.touch(now_ms());
                                egress_mgr.broadcast(buf[..n].to_vec()).await;
                            }
                            Err(e) => {
                                eprintln!("入口 {} 读错误: {}", conn_id, e);
                                break;
                            }
                        }
                    }
                }
            }
        }
        Some(frame_cfg) => {
            loop {
                tokio::select! {
                    _ = shutdown.changed() => {
                        if *shutdown.borrow() {
                            println!("入口连接 {} 收到关闭信号", conn_id);
                            break;
                        }
                    }
                    res = read_frame(&mut reader, &frame_cfg) => {
                        match res {
                            Ok(Some(frame)) => {
                                conn.touch(now_ms());
                                egress_mgr.broadcast(frame.bytes).await;
                            }
                            Ok(None) => break,
                            Err(e) => {
                                eprintln!("入口 {} 读帧错误: {}", conn_id, e);
                                break;
                            }
                        }
                    }
                }
            }
        }
    }

    ingress_mgr.remove(conn_id).await;
    router.remove_conn(conn_id).await;
}