mod conf;
mod connection;
mod frame;
mod manager;
mod router;
mod server;

use conf::load_config;
use manager::ConnectionManager;
use router::Route;
use server::{start_ingress, start_egress};
use crate::server::admin::start_admin;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let app_cfg = load_config("conf.toml")?;

    let ingress_mgr = ConnectionManager::start();
    let egress_mgr = ConnectionManager::start();
    let route = Route::start();

    let frame_cfg = frame::FrameConfig::from_section(&app_cfg.frame)?;

    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);

    let ingress_task = start_ingress(
        &app_cfg.broker.ingress_addr,
        ingress_mgr.clone(),
        egress_mgr.clone(),
        route.clone(),
        frame_cfg.clone(),
        shutdown_rx.clone(),
    ).await?;

    let egress_task = start_egress(
        &app_cfg.broker.egress_addr,
        egress_mgr.clone(),
        shutdown_rx.clone(),
    ).await?;

    let admin_task = start_admin(
        &app_cfg.broker.admin_addr,   // conf.toml 里配 "127.0.0.1:9900"
        ingress_mgr.clone(),
        egress_mgr.clone(),
        route.clone(),
        shutdown_tx.clone(),
        shutdown_rx.clone(),
    ).await?;

    println!("Broker 已启动");

    tokio::select! {
        _ = ingress_task => println!("入口任务退出"),
        _ = egress_task => println!("出口任务退出"),
        _ = admin_task => println!("出口任务退出"),
        _ = tokio::signal::ctrl_c() => {
            println!("收到 Ctrl+C，开始优雅关闭");
            let _ = shutdown_tx.send(true);
        }
    }

    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    ingress_mgr.shutdown().await;
    egress_mgr.shutdown().await;
    println!("Broker 已关闭");
    Ok(())
}