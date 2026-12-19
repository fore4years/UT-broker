// src/conf.rs
use serde::Deserialize;
use std::fs;
use anyhow::{Context, Result};

#[derive(Debug, Clone, Deserialize)]
pub struct AppConfig {
    pub broker: BrokerConfig,
    #[serde(default)]
    pub frame: FrameSection,
}

#[derive(Debug, Clone, Deserialize)]
pub struct BrokerConfig {
    pub ingress_addr: String,
    pub egress_addr: String,
    pub admin_addr: String,
    #[serde(default = "default_mode")]
    pub mode: String,
}

fn default_mode() -> String { "long".into() }

#[derive(Debug, Clone, Deserialize, Default)]
pub struct FrameSection {
    #[serde(default)]
    pub enabled: bool,

    // 只有 enabled=true 时有效
    pub mode: Option<String>,
    pub len_offset: Option<usize>,
    pub len_size: Option<usize>,
    pub endian: Option<String>,
    pub len_type: Option<String>,
    pub len_adjust: Option<i64>,
    pub max_frame_size: Option<usize>,
}

pub fn load_config(path: &str) -> Result<AppConfig> {
    let content = fs::read_to_string(path)
        .with_context(|| format!("读取配置文件失败: {}", path))?;
    let cfg: AppConfig = toml::from_str(&content)
        .with_context(|| format!("解析配置文件失败: {}", path))?;
    Ok(cfg)
}