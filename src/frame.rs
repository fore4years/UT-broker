use std::io::ErrorKind;
use anyhow::{anyhow, Context, bail};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use crate::conf::FrameSection;

#[derive(Debug, Clone, Copy)]
pub enum Endian{Big, Little }

#[derive(Debug, Copy, Clone)]
pub enum LenType{Total, Payload}

#[derive(Debug, Clone)]
pub struct FixedHeaderConfig {
    pub len_offset: usize,
    pub len_size: usize,
    pub endian: Endian,
    pub len_type: LenType,
    pub len_adjust: i64,
    pub max_frame_size: usize,
}

#[derive(Debug, Clone)]
pub enum FrameConfig {
    FixedHeader(FixedHeaderConfig),
    // Delimiter(...) 可后续加
}

impl FrameConfig {
    /// 从配置段构造；enabled=false 返回 None（表示不解析）
    pub fn from_section(sec: &FrameSection) -> anyhow::Result<Option<Self>> {
        if !sec.enabled {
            return Ok(None);
        }

        let mode = sec.mode.as_deref().unwrap_or("fixed_header");
        match mode {
            "fixed_header" => {
                let len_offset = sec.len_offset.context("frame.len_offset 缺失")?;
                let len_size = sec.len_size.context("frame.len_size 缺失")?;
                let endian = match sec.endian.as_deref().unwrap_or("big") {
                    "big" => Endian::Big,
                    "little" => Endian::Little,
                    other => bail!("不支持的 endian: {}", other),
                };
                let len_type = match sec.len_type.as_deref().unwrap_or("payload") {
                    "total" => LenType::Total,
                    "payload" => LenType::Payload,
                    other => bail!("不支持的 len_type: {}", other),
                };
                let len_adjust = sec.len_adjust.unwrap_or(0);
                let max_frame_size = sec.max_frame_size.unwrap_or(1024 * 1024);

                Ok(Some(FrameConfig::FixedHeader(FixedHeaderConfig {
                    len_offset,
                    len_size,
                    endian,
                    len_type,
                    len_adjust,
                    max_frame_size,
                })))
            }
            other => bail!("不支持的 frame.mode: {}", other),
        }
    }
}

/// 解析出来的原始帧（保留完整字节，业务层再决定怎么解字段）
pub struct RawFrame {
    pub bytes: Vec<u8>,
}

impl RawFrame {
    pub async fn write_to<W: AsyncWriteExt + Unpin>(&self, w: &mut W) -> std::io::Result<()> {
        w.write_all(&self.bytes).await?;
        w.flush().await
    }
}

pub async fn read_frame(
    reader: &mut OwnedReadHalf,
    cfg: &FrameConfig,
) -> anyhow::Result<Option<RawFrame>> {
    match cfg {
        FrameConfig::FixedHeader(fh) => read_fixed_header(reader, fh).await,
    }
}

async fn read_fixed_header(reader: &mut OwnedReadHalf, cfg: &FixedHeaderConfig) -> anyhow::Result<Option<RawFrame>> {
    let head_need = cfg.len_offset + cfg.len_size;
    let mut buf = vec![0u8; head_need];

    match reader.read_exact(&mut buf).await {
        Ok(_) => {}
        Err(e) if e.kind() == ErrorKind::UnexpectedEof  => return Ok(None),
        Err(e) => return Err(e.into()),
    }

    let len_bytes = &buf[cfg.len_offset..cfg.len_offset + cfg.len_size];
    let raw_len:u64 = match (cfg.len_size, cfg.endian) {
        (2, Endian::Big) => u16::from_be_bytes([len_bytes[0], len_bytes[1]]) as u64,
        (2, Endian::Little) => u16::from_le_bytes([len_bytes[0], len_bytes[1]]) as u64,
        (4, Endian::Little) => u32::from_le_bytes([len_bytes[0], len_bytes[1], len_bytes[2], len_bytes[3]]) as u64,
        (4, Endian::Big) => u32::from_be_bytes([len_bytes[0], len_bytes[1], len_bytes[2], len_bytes[3]]) as u64,
        _ => return Err(anyhow!("unsupported len_size")),
    };

    let total_len: usize = match cfg.len_type {
        LenType::Total => (raw_len as i64 + cfg.len_adjust) as usize,
        LenType::Payload => ((head_need as i64) + (raw_len as i64) + cfg.len_adjust) as usize,
    };

    if total_len > cfg.max_frame_size || total_len < head_need {
        return Err(anyhow!("帧长度不合法"));
    }

    // 4. 补齐剩余字节（总长 - 已读 header_need）
    let remain = total_len - head_need;
    if remain > 0 {
        let mut rest = vec![0u8; remain];
        reader.read_exact(&mut rest).await?;
        buf.extend_from_slice(&rest);
    }

    Ok(Some(RawFrame { bytes: buf }))
}

pub async fn write_raw(writer: &mut OwnedWriteHalf, frame: &RawFrame) -> anyhow::Result<()> {
    writer.write_all(&frame.bytes).await?;
    writer.flush().await.context("")
}