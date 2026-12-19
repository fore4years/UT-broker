use clap::{Parser, Subcommand};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

#[derive(Parser)]
#[command(name = "ctl", about = "TCP Broker 管理工具")]
struct Cli {
    #[arg(long, default_value = "127.0.0.1:9900")]
    addr: String,

    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// 查看 Broker 状态
    Status,
    /// 查看入口连接数
    CountIngress,
    /// 查看出口连接数
    CountEgress,
    /// 列出入口连接
    ListIngress,
    /// 列出出口连接
    ListEgress,
    /// 踢掉指定入口连接
    KickIngress { id: u64 },
    /// 踢掉指定出口连接
    KickEgress { id: u64 },
    /// 优雅关闭 Broker
    Shutdown,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let cli = Cli::parse();

    // 转成 Broker admin 端口能识别的文本命令
    let cmd = match &cli.command {
        Commands::Status => "status".to_string(),
        Commands::CountIngress => "count-ingress".to_string(),
        Commands::CountEgress => "count-egress".to_string(),
        Commands::ListIngress => "list-ingress".to_string(),
        Commands::ListEgress => "list-egress".to_string(),
        Commands::KickIngress { id } => format!("kick-ingress {}", id),
        Commands::KickEgress { id } => format!("kick-egress {}", id),
        Commands::Shutdown => "shutdown".to_string(),
    };

    let mut stream = tokio::net::TcpStream::connect("127.0.0.1:9900").await?;
    stream.write_all(format!("{}\n", cmd).as_bytes()).await?;
    stream.flush().await?;
    stream.shutdown().await?;

    let mut reader = BufReader::new(stream).lines();
    while let Ok(Some(line)) = reader.next_line().await {
        println!("{}", line);
    }
    Ok(())
}