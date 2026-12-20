//! Output identity and private opt-in broker protocol; never model input.
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone)]
pub struct OutputItem {
    pub thread: String,
    pub turn: String,
    pub item: String,
    pub phase: String,
    pub text: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct FileManifest {
    pub field: String,
    pub filename: String,
    pub sha256: String,
    pub size: u64,
}

impl FileManifest {
    pub fn payload(&self, chat: i64, topic: i64) -> serde_json::Value {
        let field = &self.field;
        let mut value = serde_json::json!({"chat_id":chat,field:{"filename":self.filename,"sha256":self.sha256,"size":self.size}});
        if topic > 0 {
            value["message_thread_id"] = topic.into();
        }
        value
    }
}

pub fn file_field(path: &std::path::Path) -> &'static str {
    match path
        .extension()
        .and_then(|s| s.to_str())
        .unwrap_or_default()
        .to_ascii_lowercase()
        .as_str()
    {
        "png" | "jpg" | "jpeg" | "webp" => "photo",
        "mp3" | "wav" | "m4a" | "ogg" => "audio",
        "mp4" | "mov" | "webm" => "video",
        _ => "document",
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct DeliveryProof {
    pub schema: u8,
    pub op_id: String,
    pub session_id: i64,
    pub turn_id: i64,
    pub native_instance_id: String,
    pub provider_thread_id: String,
    pub provider_turn_id: String,
    pub item_id: String,
    pub chunk_index: usize,
    pub revision: usize,
    pub method: String,
    pub chat_id: i64,
    pub message_thread_id: i64,
    pub payload_sha256: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub file_manifest: Option<FileManifest>,
}

/// Bounded, no-follow file read used immediately before upload verification.
pub fn read_file(path: &std::path::Path, size: u64) -> anyhow::Result<Vec<u8>> {
    use std::io::Read;
    anyhow::ensure!(size <= 32 * 1024 * 1024, "output file exceeds upload quota");
    let mut options = std::fs::OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
    }
    let file = options.open(path)?;
    anyhow::ensure!(
        file.metadata()?.is_file() && file.metadata()?.len() == size,
        "output file size/type changed"
    );
    let mut bytes = Vec::new();
    file.take(size + 1).read_to_end(&mut bytes)?;
    anyhow::ensure!(
        bytes.len() as u64 == size,
        "output file size changed during read"
    );
    Ok(bytes)
}

pub enum Operation {
    Send(Box<DeliveryProof>),
    Known(Box<crate::telegram::Message>),
    Held,
}
