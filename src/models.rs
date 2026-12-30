use chrono::{DateTime, Local};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

pub const DEFAULT_STOAT_API_URL: &str = "https://api.stoat.chat";
pub const DEFAULT_MAX_FILE_SIZE_MB: f32 = 20.0;

pub fn max_bytes_from_mb(mb: f32) -> usize {
    (mb.clamp(1.0, 500.0) as f64 * 1_000_000.0) as usize
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ChannelLink {
    pub id: String,
    pub enabled: bool,
    pub discord_guild_id: String,
    pub discord_guild_name: String,
    pub discord_channel_id: String,
    pub discord_channel_name: String,
    pub discord_parent_id: Option<String>,
    pub discord_is_thread: bool,
    pub stoat_server_id: String,
    pub stoat_server_name: String,
    pub stoat_channel_id: String,
    pub stoat_channel_name: String,
    #[serde(default)]
    pub relayed_count: u64,
}

impl ChannelLink {
    pub fn new(
        discord_guild: &DiscordGuild,
        discord_channel: &DiscordChannelItem,
        stoat_server: &StoatServer,
        stoat_channel: &StoatChannelItem,
    ) -> Self {
        Self {
            id: Uuid::new_v4().to_string(),
            enabled: true,
            discord_guild_id: discord_guild.id.clone(),
            discord_guild_name: discord_guild.name.clone(),
            discord_channel_id: discord_channel.id.clone(),
            discord_channel_name: discord_channel.display_label(),
            discord_parent_id: discord_channel.parent_id.clone(),
            discord_is_thread: discord_channel.is_thread,
            stoat_server_id: stoat_server.id.clone(),
            stoat_server_name: stoat_server.name.clone(),
            stoat_channel_id: stoat_channel.id.clone(),
            stoat_channel_name: stoat_channel.name.clone(),
            relayed_count: 0,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AppConfig {
    pub discord_bot_key: String,
    pub stoat_bot_key: String,
    #[serde(default = "default_stoat_url")]
    pub stoat_api_url: String,
    #[serde(default = "default_true")]
    pub always_on: bool,
    #[serde(default)]
    pub ffmpeg_path: String,
    #[serde(default = "default_max_size_mb")]
    pub discord_max_mb: f32,
    #[serde(default = "default_max_size_mb")]
    pub stoat_max_mb: f32,
    #[serde(default)]
    pub links: Vec<ChannelLink>,
    #[serde(default)]
    pub last_discord_guild_id: Option<String>,
    #[serde(default)]
    pub last_discord_channel_id: Option<String>,
    #[serde(default)]
    pub last_stoat_server_id: Option<String>,
    #[serde(default)]
    pub last_stoat_channel_id: Option<String>,
}

fn default_stoat_url() -> String {
    DEFAULT_STOAT_API_URL.to_string()
}

fn default_true() -> bool {
    true
}

fn default_max_size_mb() -> f32 {
    DEFAULT_MAX_FILE_SIZE_MB
}

impl Default for AppConfig {
    fn default() -> Self {
        Self {
            discord_bot_key: String::new(),
            stoat_bot_key: String::new(),
            stoat_api_url: DEFAULT_STOAT_API_URL.to_string(),
            always_on: true,
            ffmpeg_path: String::new(),
            discord_max_mb: DEFAULT_MAX_FILE_SIZE_MB,
            stoat_max_mb: DEFAULT_MAX_FILE_SIZE_MB,
            links: Vec::new(),
            last_discord_guild_id: None,
            last_discord_channel_id: None,
            last_stoat_server_id: None,
            last_stoat_channel_id: None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct DiscordGuild {
    pub id: String,
    pub name: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct DiscordChannelItem {
    pub id: String,
    pub name: String,
    pub kind: u8,
    pub parent_id: Option<String>,
    pub parent_name: Option<String>,
    pub is_thread: bool,
    pub is_forum_thread: bool,
    pub archived: bool,
}

impl DiscordChannelItem {
    pub fn display_label(&self) -> String {
        if self.is_forum_thread {
            let forum = self.parent_name.as_deref().unwrap_or("Forum");
            if self.archived {
                format!("[Forum: {}] {} (Archived)", forum, self.name)
            } else {
                format!("[Forum: {}] {}", forum, self.name)
            }
        } else if self.is_thread {
            let parent = self.parent_name.as_deref().unwrap_or("Thread");
            format!("[Thread: {}] {}", parent, self.name)
        } else {
            format!("#{}", self.name)
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct StoatServer {
    pub id: String,
    pub name: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct StoatChannelItem {
    pub id: String,
    pub server_id: Option<String>,
    pub name: String,
    pub channel_type: String,
}

impl StoatChannelItem {
    pub fn display_label(&self) -> String {
        format!("#{}", self.name)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConnectionStatus {
    Disconnected,
    Connecting,
    Connected { bot_name: String, bot_id: String },
    Error(String),
}

impl ConnectionStatus {
    pub fn is_connected(&self) -> bool {
        matches!(self, ConnectionStatus::Connected { .. })
    }

    pub fn label(&self) -> String {
        match self {
            ConnectionStatus::Disconnected => "Disconnected".to_string(),
            ConnectionStatus::Connecting => "Connecting...".to_string(),
            ConnectionStatus::Connected { bot_name, .. } => format!("Online (@{})", bot_name),
            ConnectionStatus::Error(err) => format!("Error: {}", err),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LogLevel {
    Info,
    Success,
    Warning,
    Error,
}

#[derive(Debug, Clone)]
pub struct LogEntry {
    pub timestamp: DateTime<Local>,
    pub level: LogLevel,
    pub source: String,
    pub message: String,
}

impl LogEntry {
    pub fn new(level: LogLevel, source: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            timestamp: Local::now(),
            level,
            source: source.into(),
            message: message.into(),
        }
    }
}

#[derive(Debug, Clone)]
pub struct FfmpegStatus {
    pub available: bool,
    pub ffmpeg_exe: String,
    pub ffprobe_exe: Option<String>,
    pub version_summary: String,
}

impl Default for FfmpegStatus {
    fn default() -> Self {
        Self {
            available: false,
            ffmpeg_exe: String::new(),
            ffprobe_exe: None,
            version_summary: "Checking...".to_string(),
        }
    }
}

#[derive(Debug, Clone)]
pub enum RelayCommand {
    ConnectDiscord {
        token: String,
    },
    LoadDiscordChannels {
        token: String,
        guild_id: String,
    },
    ConnectStoat {
        token: String,
        api_url: String,
    },
    DisconnectDiscord,
    DisconnectStoat,
    SetRelayActive(bool),
    UpdateLinks(Vec<ChannelLink>),
    UpdateSizeLimits {
        discord_max_mb: f32,
        stoat_max_mb: f32,
    },
    CheckFfmpeg(String),
}

#[derive(Debug, Clone)]
pub enum RelayEvent {
    DiscordStatus(ConnectionStatus),
    DiscordGuilds(Vec<DiscordGuild>),
    DiscordChannels {
        guild_id: String,
        channels: Vec<DiscordChannelItem>,
    },
    DiscordThreadAdded {
        guild_id: String,
        channel: DiscordChannelItem,
    },
    StoatStatus(ConnectionStatus),
    StoatServersAndChannels {
        servers: Vec<StoatServer>,
        channels: Vec<StoatChannelItem>,
    },
    FfmpegStatus(FfmpegStatus),
    Log(LogEntry),
    IncrementLinkCounter(String),
}

#[derive(Debug, Clone)]
pub struct DownloadedAttachment {
    pub filename: String,
    pub bytes: Vec<u8>,
    pub content_type: Option<String>,
}
