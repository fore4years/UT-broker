use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio::task::JoinHandle;

use crate::manager::ConnectionManager;
use crate::router::Route;

pub async fn start_admin(
    addr: &str,
    ingress_mgr: ConnectionManager,
    egress_mgr: ConnectionManager,
    route: Route,
    shutdown_tx: watch::Sender<bool>,
    mut shutdown_rx: watch::Receiver<bool>,
) -> anyhow::Result<JoinHandle<()>> {
    let listener = TcpListener::bind(addr).await?;
    println!("Admin 管理端口监听: {}", addr);

    let handle = tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = shutdown_rx.changed() => {
                    if *shutdown_rx.borrow() {
                        println!("admin 监听收到关闭信号");
                        break;
                    }
                }
                res = listener.accept() => {
                    let (stream, peer) = match res {
                        Ok(v) => v,
                        Err(e) => {
                            eprintln!("admin accept 错误: {}", e);
                            continue;
                        }
                    };
                    println!("ctl 已连接: {}", peer);

                    let ingress_mgr = ingress_mgr.clone();
                    let egress_mgr = egress_mgr.clone();
                    let route = route.clone();
                    let shutdown_tx = shutdown_tx.clone();

                    tokio::spawn(async move {
                        handle_admin_conn(stream, ingress_mgr, egress_mgr, route, shutdown_tx).await;
                    });
                }
            }
        }
    });

    Ok(handle)
}

async fn handle_admin_conn(
    stream: tokio::net::TcpStream,
    ingress_mgr: ConnectionManager,
    egress_mgr: ConnectionManager,
    route: Route,
    shutdown_tx: watch::Sender<bool>,
) {
    let (r, mut w) = stream.into_split();
    let mut lines = BufReader::new(r).lines();

    while let Ok(Some(line)) = lines.next_line().await {
        let line = line.trim();
        if line.is_empty() {
            continue;
        }
        println!("收到 ctl 命令: {}", line);

        // 拆成命令 + 参数
        let mut parts = line.split_whitespace();
        let cmd = parts.next().unwrap_or("");
        let arg = parts.next();

        let resp = match cmd {
            "status" => {
                let i = ingress_mgr.count().await;
                let e = egress_mgr.count().await;
                let sd = *shutdown_tx.borrow();
                format!("ingress={} egress={} shutdown={}\n", i, e, sd)
            }
            "count-ingress" => format!("{}\n", ingress_mgr.count().await),
            "count-egress" => format!("{}\n", egress_mgr.count().await),
            "list-ingress" => {
                let list = ingress_mgr.list().await;
                let s: Vec<String> = list.iter().map(|(id, addr)| format!("{} {}", id, addr)).collect();
                format!("{}\n", s.join("\n"))
            }
            "list-egress" => {
                let list = egress_mgr.list().await;
                let s: Vec<String> = list.iter().map(|(id, addr)| format!("{} {}", id, addr)).collect();
                format!("{}\n", s.join("\n"))
            }
            "kick-ingress" => match arg.and_then(|s| s.parse::<u64>().ok()) {
                Some(id) => {
                    ingress_mgr.remove(id).await;
                    format!("kicked ingress {}\n", id)
                }
                None => "err: usage kick-ingress <id>\n".to_string(),
            },
            "kick-egress" => match arg.and_then(|s| s.parse::<u64>().ok()) {
                Some(id) => {
                    egress_mgr.remove(id).await;
                    format!("kicked egress {}\n", id)
                }
                None => "err: usage kick-egress <id>\n".to_string(),
            },
            "route-list" => {
                let list = route.list().await;
                if list.is_empty() {
                    "route table empty\n".to_string()
                } else {
                    let s: Vec<String> = list
                        .iter()
                        .map(|(topic, ids)| format!("{} -> {:?}", topic, ids))
                        .collect();
                    format!("{}\n", s.join("\n"))
                }
            }
            "shutdown" => {
                let _ = shutdown_tx.send(true);
                "shutting down\n".to_string()
            }
            _ => format!("unknown command: {}\n", line),
        };

        if w.write_all(resp.as_bytes()).await.is_err() {
            break;
        }
        let _ = w.flush().await;
        break;
    }

    println!("ctl 连接断开");
}