use crate::models::AppConfig;
use directories::ProjectDirs;
use std::fs;
use std::path::PathBuf;

pub fn config_file_path() -> PathBuf {
    if let Some(proj_dirs) = ProjectDirs::from("com", "CraftRelay", "DiscordStoatRelay") {
        let dir = proj_dirs.config_dir();
        if fs::create_dir_all(dir).is_ok() {
            return dir.join("config.json");
        }
    }
    if let Ok(exe) = std::env::current_exe() {
        if let Some(parent) = exe.parent() {
            return parent.join("discord_stoat_relay_config.json");
        }
    }
    PathBuf::from("discord_stoat_relay_config.json")
}

pub fn load_config() -> AppConfig {
    let path = config_file_path();
    match fs::read_to_string(&path) {
        Ok(raw) => serde_json::from_str::<AppConfig>(&raw).unwrap_or_default(),
        Err(_) => AppConfig::default(),
    }
}

pub fn save_config(cfg: &AppConfig) -> Result<(), String> {
    let path = config_file_path();
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).map_err(|e| format!("Failed creating config dir: {}", e))?;
    }
    let json = serde_json::to_string_pretty(cfg)
        .map_err(|e| format!("Failed serializing config: {}", e))?;
    let tmp = path.with_extension("json.tmp");
    fs::write(&tmp, &json).map_err(|e| format!("Failed writing temp config: {}", e))?;
    fs::rename(&tmp, &path).map_err(|e| format!("Failed replacing config file: {}", e))?;
    Ok(())
}
