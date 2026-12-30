use crate::config::config_file_path;
use crate::models::ChannelLink;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fs;
use std::path::PathBuf;

const MAX_SYNC_RECORDS: usize = 5000;

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub enum SyncPlatform {
    Discord,
    Stoat,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct ChannelCheckpoint {
    #[serde(default)]
    pub discord_last_ts_ms: Option<i64>,
    #[serde(default)]
    pub stoat_last_ts_ms: Option<i64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RelayedTarget {
    pub link_id: String,
    pub dest_channel_id: String,
    pub dest_message_ids: Vec<String>,
    #[serde(default)]
    pub via_webhook: bool,
    #[serde(default)]
    pub discord_parent_id: Option<String>,
    #[serde(default)]
    pub discord_is_thread: bool,
    #[serde(default)]
    pub author_name: String,
    #[serde(default)]
    pub fallback_prefixed: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MessageSyncRecord {
    pub source_platform: SyncPlatform,
    pub source_channel_id: String,
    pub source_message_id: String,
    pub targets: Vec<RelayedTarget>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct SyncState {
    #[serde(default)]
    pub checkpoints: HashMap<String, ChannelCheckpoint>,
    #[serde(default)]
    pub records: Vec<MessageSyncRecord>,
}

impl SyncState {
    /// Ensure every configured link has baseline timestamps so brand-new links
    /// start tracking from creation/startup instead of dumping ancient channel history.
    pub fn ensure_checkpoints_for_links(&mut self, links: &[ChannelLink], now_ms: i64) -> bool {
        let mut changed = false;
        for link in links {
            let entry = self.checkpoints.entry(link.id.clone()).or_default();
            if entry.discord_last_ts_ms.is_none() {
                entry.discord_last_ts_ms = Some(now_ms);
                changed = true;
            }
            if entry.stoat_last_ts_ms.is_none() {
                entry.stoat_last_ts_ms = Some(now_ms);
                changed = true;
            }
        }
        changed
    }

    pub fn get_checkpoint_ms(&self, link_id: &str, platform: SyncPlatform) -> Option<i64> {
        let cp = self.checkpoints.get(link_id)?;
        match platform {
            SyncPlatform::Discord => cp.discord_last_ts_ms,
            SyncPlatform::Stoat => cp.stoat_last_ts_ms,
        }
    }

    /// Advance the checkpoint monotonically forward.
    pub fn advance_checkpoint(&mut self, link_id: &str, platform: SyncPlatform, ts_ms: i64) -> bool {
        let entry = self.checkpoints.entry(link_id.to_string()).or_default();
        let slot = match platform {
            SyncPlatform::Discord => &mut entry.discord_last_ts_ms,
            SyncPlatform::Stoat => &mut entry.stoat_last_ts_ms,
        };
        match *slot {
            Some(prev) if ts_ms <= prev => false,
            _ => {
                *slot = Some(ts_ms);
                true
            }
        }
    }

    pub fn has_source_record(&self, platform: SyncPlatform, channel_id: &str, message_id: &str) -> bool {
        self.records.iter().any(|r| {
            r.source_platform == platform
                && r.source_channel_id == channel_id
                && r.source_message_id == message_id
        })
    }

    pub fn record_relayed(
        &mut self,
        source_platform: SyncPlatform,
        source_channel_id: String,
        source_message_id: String,
        target: RelayedTarget,
    ) {
        if target.dest_message_ids.is_empty() {
            return;
        }
        if let Some(existing) = self.records.iter_mut().find(|r| {
            r.source_platform == source_platform
                && r.source_channel_id == source_channel_id
                && r.source_message_id == source_message_id
        }) {
            if !existing
                .targets
                .iter()
                .any(|t| t.link_id == target.link_id && t.dest_channel_id == target.dest_channel_id)
            {
                existing.targets.push(target);
            }
        } else {
            self.records.push(MessageSyncRecord {
                source_platform,
                source_channel_id,
                source_message_id,
                targets: vec![target],
            });
            if self.records.len() > MAX_SYNC_RECORDS {
                let excess = self.records.len() - MAX_SYNC_RECORDS;
                self.records.drain(0..excess);
            }
        }
    }

    pub fn find_source_targets(
        &self,
        source_platform: SyncPlatform,
        channel_id: &str,
        message_id: &str,
    ) -> Option<Vec<RelayedTarget>> {
        self.records
            .iter()
            .find(|r| {
                r.source_platform == source_platform
                    && r.source_channel_id == channel_id
                    && r.source_message_id == message_id
            })
            .map(|r| r.targets.clone())
    }

    /// Take and remove a mapping when a message is deleted on either side:
    /// - If `(platform, channel_id, message_id)` was the original source, returns `(dest_platform, targets)`.
    /// - If it was one of the relayed destination messages, returns `(source_platform, [synthetic target pointing back to original])`.
    pub fn take_delete_counterparts(
        &mut self,
        platform: SyncPlatform,
        channel_id: &str,
        message_id: &str,
    ) -> Option<(SyncPlatform, Vec<RelayedTarget>)> {
        // Case 1: The original source message was deleted
        if let Some(pos) = self.records.iter().position(|r| {
            r.source_platform == platform
                && r.source_channel_id == channel_id
                && r.source_message_id == message_id
        }) {
            let rec = self.records.remove(pos);
            let dest_platform = match rec.source_platform {
                SyncPlatform::Discord => SyncPlatform::Stoat,
                SyncPlatform::Stoat => SyncPlatform::Discord,
            };
            return Some((dest_platform, rec.targets));
        }

        // Case 2: A relayed destination copy was deleted (e.g. by a moderator) -> delete counterpart(s)
        let expected_source = match platform {
            SyncPlatform::Discord => SyncPlatform::Stoat,
            SyncPlatform::Stoat => SyncPlatform::Discord,
        };
        for idx in 0..self.records.len() {
            if self.records[idx].source_platform != expected_source {
                continue;
            }
            let matched = self.records[idx].targets.iter().any(|t| {
                t.dest_channel_id == channel_id
                    && t.dest_message_ids.iter().any(|id| id == message_id)
            });
            if matched {
                let rec = self.records.remove(idx);
                let orig_target = RelayedTarget {
                    link_id: rec
                        .targets
                        .first()
                        .map(|t| t.link_id.clone())
                        .unwrap_or_default(),
                    dest_channel_id: rec.source_channel_id,
                    dest_message_ids: vec![rec.source_message_id],
                    via_webhook: false,
                    discord_parent_id: None,
                    discord_is_thread: false,
                    author_name: String::new(),
                    fallback_prefixed: false,
                };
                return Some((rec.source_platform, vec![orig_target]));
            }
        }

        None
    }
}

pub fn sync_state_file_path() -> PathBuf {
    let cfg = config_file_path();
    cfg.with_file_name("sync_state.json")
}

pub fn load_sync_state() -> SyncState {
    let path = sync_state_file_path();
    match fs::read_to_string(&path) {
        Ok(raw) => serde_json::from_str::<SyncState>(&raw).unwrap_or_default(),
        Err(_) => SyncState::default(),
    }
}

pub fn save_sync_state(state: &SyncState) -> Result<(), String> {
    let path = sync_state_file_path();
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).map_err(|e| format!("Failed creating sync state dir: {}", e))?;
    }
    let json = serde_json::to_string_pretty(state)
        .map_err(|e| format!("Failed serializing sync state: {}", e))?;
    let tmp = path.with_extension("json.tmp");
    fs::write(&tmp, &json).map_err(|e| format!("Failed writing temp sync state: {}", e))?;
    fs::rename(&tmp, &path).map_err(|e| format!("Failed replacing sync state file: {}", e))?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_checkpoint_monotonic_advance() {
        let mut st = SyncState::default();
        assert!(st.advance_checkpoint("link1", SyncPlatform::Discord, 1000));
        assert!(!st.advance_checkpoint("link1", SyncPlatform::Discord, 900));
        assert!(!st.advance_checkpoint("link1", SyncPlatform::Discord, 1000));
        assert!(st.advance_checkpoint("link1", SyncPlatform::Discord, 1500));
        assert_eq!(st.get_checkpoint_ms("link1", SyncPlatform::Discord), Some(1500));
        assert_eq!(st.get_checkpoint_ms("link1", SyncPlatform::Stoat), None);
    }

    #[test]
    fn test_record_edit_and_delete_counterparts() {
        let mut st = SyncState::default();
        st.record_relayed(
            SyncPlatform::Discord,
            "dc_ch".into(),
            "dc_msg_1".into(),
            RelayedTarget {
                link_id: "link1".into(),
                dest_channel_id: "st_ch".into(),
                dest_message_ids: vec!["st_msg_1".into()],
                via_webhook: false,
                discord_parent_id: None,
                discord_is_thread: false,
                author_name: "Alice".into(),
                fallback_prefixed: false,
            },
        );

        let targets = st
            .find_source_targets(SyncPlatform::Discord, "dc_ch", "dc_msg_1")
            .unwrap();
        assert_eq!(targets[0].dest_message_ids, vec!["st_msg_1"]);

        // Delete from source
        let (dest_plat, del_targets) = st
            .take_delete_counterparts(SyncPlatform::Discord, "dc_ch", "dc_msg_1")
            .unwrap();
        assert_eq!(dest_plat, SyncPlatform::Stoat);
        assert_eq!(del_targets[0].dest_message_ids, vec!["st_msg_1"]);
        // Removed so repeat delete echo does nothing
        assert!(st
            .take_delete_counterparts(SyncPlatform::Stoat, "st_ch", "st_msg_1")
            .is_none());
    }
}
