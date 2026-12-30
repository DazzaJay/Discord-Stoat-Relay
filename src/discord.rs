use crate::models::{DiscordChannelItem, DiscordGuild, DownloadedAttachment};
use chrono::DateTime;
use futures_util::{SinkExt, StreamExt};
use reqwest::multipart::{Form, Part};
use reqwest::{Client, RequestBuilder, Response};
use serde::Deserialize;
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use tokio::sync::{mpsc, watch, Mutex};
use tokio::time::{sleep, Duration};
use tokio_tungstenite::{connect_async, tungstenite::Message};

const DISCORD_API_BASE: &str = "https://discord.com/api/v10";

#[derive(Debug, Clone)]
pub struct DiscordAttachmentMeta {
    pub filename: String,
    pub url: String,
    pub content_type: Option<String>,
    #[allow(dead_code)]
    pub size: u64,
}

#[derive(Debug, Clone)]
pub struct DiscordInboundMessage {
    pub id: String,
    pub channel_id: String,
    #[allow(dead_code)]
    pub guild_id: Option<String>,
    pub author_name: String,
    pub author_avatar_url: Option<String>,
    pub content: String,
    pub attachments: Vec<DiscordAttachmentMeta>,
    pub timestamp_ms: i64,
}

#[derive(Debug, Clone)]
pub struct DiscordSentInfo {
    pub message_ids: Vec<String>,
    pub via_webhook: bool,
    pub fallback_prefixed: bool,
}

#[derive(Debug, Deserialize)]
struct ApiUser {
    id: String,
    username: String,
    global_name: Option<String>,
}

#[derive(Debug, Deserialize)]
struct ApiGuild {
    id: String,
    name: String,
}

#[derive(Debug, Deserialize)]
struct ApiChannel {
    id: String,
    name: Option<String>,
    #[serde(rename = "type")]
    kind: u8,
    parent_id: Option<String>,
    #[serde(default)]
    position: i32,
    thread_metadata: Option<ApiThreadMetadata>,
}

#[derive(Debug, Deserialize)]
struct ApiThreadMetadata {
    #[serde(default)]
    archived: bool,
}

#[derive(Debug, Deserialize)]
struct ApiThreadsResponse {
    #[serde(default)]
    threads: Vec<ApiChannel>,
}

#[derive(Debug, Deserialize)]
struct ApiWebhook {
    id: String,
    name: Option<String>,
    token: Option<String>,
}

#[derive(Clone)]
pub struct DiscordClient {
    http: Client,
    token: String,
    webhook_cache: Arc<Mutex<HashMap<String, (String, String)>>>,
    known_webhook_ids: Arc<Mutex<HashSet<String>>>,
}

impl DiscordClient {
    pub fn new(token: String) -> Self {
        let http = Client::builder()
            .user_agent("DiscordStoatRelay/0.1")
            .build()
            .unwrap_or_else(|_| Client::new());
        Self {
            http,
            token: token.trim().to_string(),
            webhook_cache: Arc::new(Mutex::new(HashMap::new())),
            known_webhook_ids: Arc::new(Mutex::new(HashSet::new())),
        }
    }

    pub fn auth_header(&self) -> String {
        let t = self.token.trim();
        if t.starts_with("Bot ") {
            t.to_string()
        } else {
            format!("Bot {}", t)
        }
    }

    #[allow(dead_code)]
    pub fn known_webhook_ids(&self) -> Arc<Mutex<HashSet<String>>> {
        self.known_webhook_ids.clone()
    }

    pub async fn get_me(&self) -> Result<(String, String), String> {
        let resp = self
            .http
            .get(format!("{}/users/@me", DISCORD_API_BASE))
            .header("Authorization", self.auth_header())
            .send()
            .await
            .map_err(|e| format!("Discord /users/@me failed: {}", e))?;

        if !resp.status().is_success() {
            let status = resp.status();
            let text = resp.text().await.unwrap_or_default();
            return Err(format!("Discord auth failed ({}): {}", status, text));
        }

        let user: ApiUser = resp
            .json()
            .await
            .map_err(|e| format!("Failed parsing Discord user: {}", e))?;
        let display = user.global_name.unwrap_or(user.username);
        Ok((user.id, display))
    }

    pub async fn get_gateway_url(&self) -> Result<String, String> {
        let resp = self
            .http
            .get(format!("{}/gateway/bot", DISCORD_API_BASE))
            .header("Authorization", self.auth_header())
            .send()
            .await
            .map_err(|e| format!("Discord /gateway/bot failed: {}", e))?;

        if !resp.status().is_success() {
            let status = resp.status();
            let text = resp.text().await.unwrap_or_default();
            return Err(format!("Discord gateway lookup failed ({}): {}", status, text));
        }

        let val: Value = resp
            .json()
            .await
            .map_err(|e| format!("Failed parsing gateway JSON: {}", e))?;
        let url = val
            .get("url")
            .and_then(|v| v.as_str())
            .unwrap_or("wss://gateway.discord.gg");
        Ok(format!("{}/?v=10&encoding=json", url.trim_end_matches('/')))
    }

    pub async fn get_guilds(&self) -> Result<Vec<DiscordGuild>, String> {
        let resp = self
            .http
            .get(format!("{}/users/@me/guilds", DISCORD_API_BASE))
            .header("Authorization", self.auth_header())
            .send()
            .await
            .map_err(|e| format!("Discord /users/@me/guilds failed: {}", e))?;

        if !resp.status().is_success() {
            let status = resp.status();
            let text = resp.text().await.unwrap_or_default();
            return Err(format!("Failed loading Discord servers ({}): {}", status, text));
        }

        let guilds: Vec<ApiGuild> = resp
            .json()
            .await
            .map_err(|e| format!("Failed parsing Discord guilds: {}", e))?;

        let mut list: Vec<DiscordGuild> = guilds
            .into_iter()
            .map(|g| DiscordGuild {
                id: g.id,
                name: g.name,
            })
            .collect();
        list.sort_by(|a, b| a.name.to_lowercase().cmp(&b.name.to_lowercase()));
        Ok(list)
    }

    pub async fn get_guild_channels_and_threads(
        &self,
        guild_id: &str,
    ) -> Result<Vec<DiscordChannelItem>, String> {
        let resp = self
            .http
            .get(format!("{}/guilds/{}/channels", DISCORD_API_BASE, guild_id))
            .header("Authorization", self.auth_header())
            .send()
            .await
            .map_err(|e| format!("Failed loading Discord channels: {}", e))?;

        if !resp.status().is_success() {
            let status = resp.status();
            let text = resp.text().await.unwrap_or_default();
            return Err(format!("Discord channels error ({}): {}", status, text));
        }

        let raw_channels: Vec<ApiChannel> = resp
            .json()
            .await
            .map_err(|e| format!("Failed parsing Discord channels: {}", e))?;

        let mut parent_names: HashMap<String, String> = HashMap::new();
        let mut forum_ids: Vec<String> = Vec::new();
        let mut forum_id_set: HashSet<String> = HashSet::new();

        for ch in &raw_channels {
            let name = ch.name.clone().unwrap_or_else(|| ch.id.clone());
            parent_names.insert(ch.id.clone(), name);
            if ch.kind == 15 {
                forum_ids.push(ch.id.clone());
                forum_id_set.insert(ch.id.clone());
            }
        }

        let mut items: Vec<DiscordChannelItem> = Vec::new();
        let mut seen_ids: HashSet<String> = HashSet::new();

        // Standard text (0) and announcement (5) channels
        let mut standard_channels: Vec<&ApiChannel> = raw_channels
            .iter()
            .filter(|c| c.kind == 0 || c.kind == 5)
            .collect();
        standard_channels.sort_by_key(|c| c.position);

        for ch in standard_channels {
            seen_ids.insert(ch.id.clone());
            items.push(DiscordChannelItem {
                id: ch.id.clone(),
                name: ch.name.clone().unwrap_or_else(|| "unnamed".to_string()),
                kind: ch.kind,
                parent_id: ch.parent_id.clone(),
                parent_name: ch
                    .parent_id
                    .as_ref()
                    .and_then(|pid| parent_names.get(pid).cloned()),
                is_thread: false,
                is_forum_thread: false,
                archived: false,
            });
        }

        // Active threads across the guild (includes Forum Threads!)
        if let Ok(t_resp) = self
            .http
            .get(format!("{}/guilds/{}/threads/active", DISCORD_API_BASE, guild_id))
            .header("Authorization", self.auth_header())
            .send()
            .await
        {
            if t_resp.status().is_success() {
                if let Ok(parsed) = t_resp.json::<ApiThreadsResponse>().await {
                    for th in parsed.threads {
                        if seen_ids.insert(th.id.clone()) {
                            let is_forum = th
                                .parent_id
                                .as_ref()
                                .map(|pid| forum_id_set.contains(pid))
                                .unwrap_or(false);
                            let p_name = th
                                .parent_id
                                .as_ref()
                                .and_then(|pid| parent_names.get(pid).cloned());
                            items.push(DiscordChannelItem {
                                id: th.id,
                                name: th.name.unwrap_or_else(|| "thread".to_string()),
                                kind: th.kind,
                                parent_id: th.parent_id,
                                parent_name: p_name,
                                is_thread: true,
                                is_forum_thread: is_forum,
                                archived: th.thread_metadata.map(|m| m.archived).unwrap_or(false),
                            });
                        }
                    }
                }
            }
        }

        // Archived public threads inside each Forum channel
        for forum_id in forum_ids {
            if let Ok(a_resp) = self
                .http
                .get(format!(
                    "{}/channels/{}/threads/archived/public",
                    DISCORD_API_BASE, forum_id
                ))
                .header("Authorization", self.auth_header())
                .send()
                .await
            {
                if a_resp.status().is_success() {
                    if let Ok(parsed) = a_resp.json::<ApiThreadsResponse>().await {
                        for th in parsed.threads {
                            if seen_ids.insert(th.id.clone()) {
                                let p_name = parent_names.get(&forum_id).cloned();
                                items.push(DiscordChannelItem {
                                    id: th.id,
                                    name: th.name.unwrap_or_else(|| "forum-thread".to_string()),
                                    kind: th.kind,
                                    parent_id: Some(forum_id.clone()),
                                    parent_name: p_name,
                                    is_thread: true,
                                    is_forum_thread: true,
                                    archived: true,
                                });
                            }
                        }
                    }
                }
            }
        }

        Ok(items)
    }

    async fn send_with_rate_limit<F>(&self, mut make_req: F) -> Result<Response, String>
    where
        F: FnMut() -> RequestBuilder,
    {
        for attempt in 0..6 {
            let resp = make_req()
                .send()
                .await
                .map_err(|e| format!("Discord HTTP request failed: {}", e))?;

            if resp.status().as_u16() == 429 && attempt < 5 {
                let hdr_wait = resp
                    .headers()
                    .get("retry-after")
                    .and_then(|v| v.to_str().ok())
                    .and_then(|s| s.parse::<f64>().ok());
                let body_text = resp.text().await.unwrap_or_default();
                let body_wait = serde_json::from_str::<Value>(&body_text)
                    .ok()
                    .and_then(|v| v.get("retry_after").and_then(|x| x.as_f64()));
                let wait_secs = hdr_wait
                    .or(body_wait)
                    .unwrap_or(1.5)
                    .clamp(0.25, 30.0)
                    + 0.15;
                sleep(Duration::from_secs_f64(wait_secs)).await;
                continue;
            }

            let remaining = resp
                .headers()
                .get("x-ratelimit-remaining")
                .and_then(|v| v.to_str().ok())
                .and_then(|s| s.parse::<u64>().ok());
            let reset_after = resp
                .headers()
                .get("x-ratelimit-reset-after")
                .and_then(|v| v.to_str().ok())
                .and_then(|s| s.parse::<f64>().ok());
            if remaining == Some(0) {
                if let Some(secs) = reset_after {
                    let wait = (secs + 0.05).clamp(0.05, 15.0);
                    sleep(Duration::from_secs_f64(wait)).await;
                }
            }

            return Ok(resp);
        }
        Err("Discord rate limit persisted after retries".to_string())
    }

    pub async fn preload_known_webhooks(&self, channel_id: &str, parent_id: Option<&str>, is_thread: bool) {
        let webhook_channel = if is_thread {
            parent_id.unwrap_or(channel_id)
        } else {
            channel_id
        };
        if let Ok(resp) = self
            .send_with_rate_limit(|| {
                self.http
                    .get(format!("{}/channels/{}/webhooks", DISCORD_API_BASE, webhook_channel))
                    .header("Authorization", self.auth_header())
            })
            .await
        {
            if resp.status().is_success() {
                if let Ok(hooks) = resp.json::<Vec<ApiWebhook>>().await {
                    let mut ids = self.known_webhook_ids.lock().await;
                    let mut cache = self.webhook_cache.lock().await;
                    for hk in hooks {
                        if hk.name.as_deref() == Some("StoatRelay") {
                            ids.insert(hk.id.clone());
                            if let Some(tok) = hk.token {
                                cache.insert(webhook_channel.to_string(), (hk.id, tok));
                            }
                        }
                    }
                }
            }
        }
    }

    async fn get_or_create_webhook(
        &self,
        target_channel_id: &str,
    ) -> Result<(String, String), String> {
        {
            let cache = self.webhook_cache.lock().await;
            if let Some(pair) = cache.get(target_channel_id) {
                return Ok(pair.clone());
            }
        }

        // Check existing webhooks on this channel
        let list_resp = self
            .send_with_rate_limit(|| {
                self.http
                    .get(format!(
                        "{}/channels/{}/webhooks",
                        DISCORD_API_BASE, target_channel_id
                    ))
                    .header("Authorization", self.auth_header())
            })
            .await?;

        if list_resp.status().is_success() {
            if let Ok(hooks) = list_resp.json::<Vec<ApiWebhook>>().await {
                for hk in hooks {
                    if hk.name.as_deref() == Some("StoatRelay") {
                        if let Some(tok) = hk.token {
                            let mut ids = self.known_webhook_ids.lock().await;
                            ids.insert(hk.id.clone());
                            let mut cache = self.webhook_cache.lock().await;
                            cache.insert(
                                target_channel_id.to_string(),
                                (hk.id.clone(), tok.clone()),
                            );
                            return Ok((hk.id, tok));
                        }
                    }
                }
            }
        }

        // Create a webhook named StoatRelay
        let create_resp = self
            .send_with_rate_limit(|| {
                self.http
                    .post(format!(
                        "{}/channels/{}/webhooks",
                        DISCORD_API_BASE, target_channel_id
                    ))
                    .header("Authorization", self.auth_header())
                    .json(&json!({ "name": "StoatRelay" }))
            })
            .await?;

        if !create_resp.status().is_success() {
            let status = create_resp.status();
            let text = create_resp.text().await.unwrap_or_default();
            return Err(format!("Create webhook failed ({}): {}", status, text));
        }

        let hk: ApiWebhook = create_resp
            .json()
            .await
            .map_err(|e| format!("Failed parsing created webhook: {}", e))?;
        let tok = hk
            .token
            .ok_or_else(|| "Created webhook did not return a token".to_string())?;

        {
            let mut ids = self.known_webhook_ids.lock().await;
            ids.insert(hk.id.clone());
        }
        {
            let mut cache = self.webhook_cache.lock().await;
            cache.insert(
                target_channel_id.to_string(),
                (hk.id.clone(), tok.clone()),
            );
        }

        Ok((hk.id, tok))
    }

    pub async fn send_relayed_message(
        &self,
        channel_id: &str,
        parent_id: Option<&str>,
        is_thread: bool,
        author_name: &str,
        avatar_url: Option<&str>,
        content: &str,
        attachments: Vec<DownloadedAttachment>,
    ) -> Result<DiscordSentInfo, String> {
        let webhook_channel = if is_thread {
            parent_id.unwrap_or(channel_id)
        } else {
            channel_id
        };

        let sanitized_name = sanitize_discord_username(author_name);
        let chunks = split_message_chunks(content, 1950);

        match self.get_or_create_webhook(webhook_channel).await {
            Ok((wh_id, wh_token)) => {
                let mut first = true;
                let mut pending_files = attachments;
                let mut created_ids = Vec::new();

                for chunk in chunks {
                    let files_now = if first {
                        first = false;
                        std::mem::take(&mut pending_files)
                    } else {
                        Vec::new()
                    };

                    if chunk.is_empty() && files_now.is_empty() {
                        continue;
                    }

                    let mut url = format!(
                        "{}/webhooks/{}/{}?wait=true",
                        DISCORD_API_BASE, wh_id, wh_token
                    );
                    if is_thread {
                        url.push_str(&format!("&thread_id={}", channel_id));
                    }

                    let mut payload = json!({
                        "username": sanitized_name,
                        "allowed_mentions": { "parse": ["users"] },
                    });
                    if !chunk.is_empty() {
                        payload["content"] = json!(chunk);
                    }
                    if let Some(av) = avatar_url {
                        if !av.is_empty() {
                            payload["avatar_url"] = json!(av);
                        }
                    }

                    let resp = self
                        .send_with_rate_limit(|| {
                            if files_now.is_empty() {
                                self.http.post(&url).json(&payload)
                            } else {
                                let mut form =
                                    Form::new().text("payload_json", payload.to_string());
                                for (idx, att) in files_now.iter().enumerate() {
                                    let part = if let Some(ct) = &att.content_type {
                                        Part::bytes(att.bytes.clone())
                                            .file_name(att.filename.clone())
                                            .mime_str(ct)
                                            .unwrap_or_else(|_| {
                                                Part::bytes(att.bytes.clone())
                                                    .file_name(att.filename.clone())
                                            })
                                    } else {
                                        Part::bytes(att.bytes.clone())
                                            .file_name(att.filename.clone())
                                    };
                                    form = form.part(format!("files[{}]", idx), part);
                                }
                                self.http.post(&url).multipart(form)
                            }
                        })
                        .await?;

                    if !resp.status().is_success() {
                        let status = resp.status();
                        let body = resp.text().await.unwrap_or_default();
                        if status.as_u16() == 404 {
                            let mut cache = self.webhook_cache.lock().await;
                            cache.remove(webhook_channel);
                        }
                        return Err(format!("Discord webhook error ({}): {}", status, body));
                    }

                    if let Ok(val) = resp.json::<Value>().await {
                        if let Some(mid) = val.get("id").and_then(|v| v.as_str()) {
                            created_ids.push(mid.to_string());
                        }
                    }
                }
                Ok(DiscordSentInfo {
                    message_ids: created_ids,
                    via_webhook: true,
                    fallback_prefixed: false,
                })
            }
            Err(_webhook_err) => {
                // Fallback: send as regular bot message with author prefix
                let mut first = true;
                let mut pending_files = attachments;
                let mut created_ids = Vec::new();

                for chunk in chunks {
                    let files_now = if first {
                        first = false;
                        std::mem::take(&mut pending_files)
                    } else {
                        Vec::new()
                    };
                    let prefixed = if chunk.is_empty() {
                        format!("**{}**:", author_name)
                    } else {
                        format!("**{}**: {}", author_name, chunk)
                    };

                    let url = format!("{}/channels/{}/messages", DISCORD_API_BASE, channel_id);
                    let payload = json!({ "content": prefixed });
                    let resp = self
                        .send_with_rate_limit(|| {
                            if files_now.is_empty() {
                                self.http
                                    .post(&url)
                                    .header("Authorization", self.auth_header())
                                    .json(&payload)
                            } else {
                                let mut form =
                                    Form::new().text("payload_json", payload.to_string());
                                for (idx, att) in files_now.iter().enumerate() {
                                    let part = Part::bytes(att.bytes.clone())
                                        .file_name(att.filename.clone());
                                    form = form.part(format!("files[{}]", idx), part);
                                }
                                self.http
                                    .post(&url)
                                    .header("Authorization", self.auth_header())
                                    .multipart(form)
                            }
                        })
                        .await?;

                    if !resp.status().is_success() {
                        let status = resp.status();
                        let body = resp.text().await.unwrap_or_default();
                        return Err(format!("Discord send error ({}): {}", status, body));
                    }

                    if let Ok(val) = resp.json::<Value>().await {
                        if let Some(mid) = val.get("id").and_then(|v| v.as_str()) {
                            created_ids.push(mid.to_string());
                        }
                    }
                }
                Ok(DiscordSentInfo {
                    message_ids: created_ids,
                    via_webhook: false,
                    fallback_prefixed: true,
                })
            }
        }
    }

    pub async fn edit_relayed_message(
        &self,
        channel_id: &str,
        parent_id: Option<&str>,
        is_thread: bool,
        via_webhook: bool,
        fallback_prefixed: bool,
        author_name: &str,
        message_ids: &[String],
        new_content: &str,
    ) -> Result<(), String> {
        let chunks = split_message_chunks(new_content, 1950);
        let webhook_channel = if is_thread {
            parent_id.unwrap_or(channel_id)
        } else {
            channel_id
        };

        for (idx, msg_id) in message_ids.iter().enumerate() {
            let chunk_text = chunks.get(idx).map(|s| s.as_str()).unwrap_or("");
            let final_text = if fallback_prefixed {
                if chunk_text.is_empty() {
                    format!("**{}**:", author_name)
                } else {
                    format!("**{}**: {}", author_name, chunk_text)
                }
            } else {
                chunk_text.to_string()
            };

            if idx > 0 && chunk_text.is_empty() {
                let _ = self
                    .delete_relayed_message(channel_id, parent_id, is_thread, via_webhook, msg_id)
                    .await;
                continue;
            }

            let payload = json!({ "content": final_text });
            if via_webhook {
                let (wh_id, wh_token) = self.get_or_create_webhook(webhook_channel).await?;
                let mut url = format!(
                    "{}/webhooks/{}/{}/messages/{}",
                    DISCORD_API_BASE, wh_id, wh_token, msg_id
                );
                if is_thread {
                    url.push_str(&format!("?thread_id={}", channel_id));
                }
                let resp = self
                    .send_with_rate_limit(|| self.http.patch(&url).json(&payload))
                    .await?;
                if !resp.status().is_success() {
                    let st = resp.status();
                    let body = resp.text().await.unwrap_or_default();
                    return Err(format!("Discord webhook edit error ({}): {}", st, body));
                }
            } else {
                let url = format!(
                    "{}/channels/{}/messages/{}",
                    DISCORD_API_BASE, channel_id, msg_id
                );
                let resp = self
                    .send_with_rate_limit(|| {
                        self.http
                            .patch(&url)
                            .header("Authorization", self.auth_header())
                            .json(&payload)
                    })
                    .await?;
                if !resp.status().is_success() {
                    let st = resp.status();
                    let body = resp.text().await.unwrap_or_default();
                    return Err(format!("Discord edit error ({}): {}", st, body));
                }
            }
        }
        Ok(())
    }

    pub async fn delete_relayed_message(
        &self,
        channel_id: &str,
        parent_id: Option<&str>,
        is_thread: bool,
        via_webhook: bool,
        message_id: &str,
    ) -> Result<(), String> {
        let webhook_channel = if is_thread {
            parent_id.unwrap_or(channel_id)
        } else {
            channel_id
        };

        if via_webhook {
            if let Ok((wh_id, wh_token)) = self.get_or_create_webhook(webhook_channel).await {
                let mut url = format!(
                    "{}/webhooks/{}/{}/messages/{}",
                    DISCORD_API_BASE, wh_id, wh_token, message_id
                );
                if is_thread {
                    url.push_str(&format!("?thread_id={}", channel_id));
                }
                if let Ok(resp) = self
                    .send_with_rate_limit(|| self.http.delete(&url))
                    .await
                {
                    if resp.status().is_success() || resp.status().as_u16() == 404 {
                        return Ok(());
                    }
                }
            }
        }

        let url = format!(
            "{}/channels/{}/messages/{}",
            DISCORD_API_BASE, channel_id, message_id
        );
        let resp = self
            .send_with_rate_limit(|| {
                self.http
                    .delete(&url)
                    .header("Authorization", self.auth_header())
            })
            .await?;

        if resp.status().is_success() || resp.status().as_u16() == 404 {
            Ok(())
        } else {
            let st = resp.status();
            let body = resp.text().await.unwrap_or_default();
            Err(format!("Discord delete error ({}): {}", st, body))
        }
    }

    pub async fn fetch_messages_since(
        &self,
        channel_id: &str,
        after_ts_ms: i64,
        our_bot_id: &str,
        parent_id: Option<&str>,
        is_thread: bool,
    ) -> Result<Vec<DiscordInboundMessage>, String> {
        self.preload_known_webhooks(channel_id, parent_id, is_thread)
            .await;

        let mut collected: Vec<DiscordInboundMessage> = Vec::new();
        let mut before_id: Option<String> = None;

        for page in 0..20 {
            if page > 0 {
                sleep(Duration::from_millis(300)).await;
            }
            let mut url = format!(
                "{}/channels/{}/messages?limit=100",
                DISCORD_API_BASE, channel_id
            );
            if let Some(ref bid) = before_id {
                url.push_str(&format!("&before={}", bid));
            }

            let resp = self
                .send_with_rate_limit(|| {
                    self.http
                        .get(&url)
                        .header("Authorization", self.auth_header())
                })
                .await?;

            if !resp.status().is_success() {
                let st = resp.status();
                let body = resp.text().await.unwrap_or_default();
                return Err(format!("Discord history fetch error ({}): {}", st, body));
            }

            let msgs: Vec<Value> = resp
                .json()
                .await
                .map_err(|e| format!("Failed parsing Discord history JSON: {}", e))?;

            if msgs.is_empty() {
                break;
            }

            let mut reached_cutoff = false;
            let mut oldest_id_in_page: Option<String> = None;

            for m in &msgs {
                if let Some(id_str) = m.get("id").and_then(|v| v.as_str()) {
                    oldest_id_in_page = Some(id_str.to_string());
                }
                let ts_ms = parse_discord_timestamp_ms(m).unwrap_or(0);
                if ts_ms <= after_ts_ms {
                    reached_cutoff = true;
                    continue;
                }
                if let Some(parsed) = parse_discord_message(m, our_bot_id, self).await {
                    collected.push(parsed);
                }
            }

            if reached_cutoff || msgs.len() < 100 {
                break;
            }
            match oldest_id_in_page {
                Some(bid) => before_id = Some(bid),
                None => break,
            }
        }

        collected.sort_by(|a, b| a.timestamp_ms.cmp(&b.timestamp_ms).then(a.id.cmp(&b.id)));
        Ok(collected)
    }

    pub async fn download_url(&self, url: &str) -> Result<Vec<u8>, String> {
        let resp = self
            .http
            .get(url)
            .send()
            .await
            .map_err(|e| format!("Download failed ({}): {}", url, e))?;
        if !resp.status().is_success() {
            return Err(format!("Download HTTP error {}", resp.status()));
        }
        let bytes = resp
            .bytes()
            .await
            .map_err(|e| format!("Failed reading download body: {}", e))?;
        Ok(bytes.to_vec())
    }
}

fn sanitize_discord_username(name: &str) -> String {
    let mut cleaned = name.trim().to_string();
    let lower = cleaned.to_ascii_lowercase();
    if lower.contains("discord") {
        cleaned = cleaned.replace("discord", "d1scord").replace("Discord", "D1scord");
    }
    if lower.contains("clyde") {
        cleaned = cleaned.replace("clyde", "clyd3").replace("Clyde", "Clyd3");
    }
    if cleaned.is_empty() {
        cleaned = "Stoat User".to_string();
    }
    cleaned.chars().take(80).collect()
}

fn split_message_chunks(content: &str, max_len: usize) -> Vec<String> {
    if content.is_empty() {
        return vec![String::new()];
    }
    let mut out = Vec::new();
    let mut current = String::new();
    for ch in content.chars() {
        if current.chars().count() >= max_len {
            out.push(std::mem::take(&mut current));
        }
        current.push(ch);
    }
    if !current.is_empty() {
        out.push(current);
    }
    out
}

pub enum DiscordGatewayUpdate {
    Connected { bot_id: String, bot_name: String },
    Disconnected(String),
    Message(DiscordInboundMessage),
    MessageEdited {
        id: String,
        channel_id: String,
        content: String,
    },
    MessagesDeleted {
        channel_id: String,
        message_ids: Vec<String>,
    },
    ThreadCreated { guild_id: String, channel: DiscordChannelItem },
    Log(String),
}

pub async fn run_discord_gateway(
    client: DiscordClient,
    mut stop_rx: watch::Receiver<bool>,
    out_tx: mpsc::UnboundedSender<DiscordGatewayUpdate>,
) {
    let mut backoff_secs = 2u64;

    loop {
        if *stop_rx.borrow() {
            break;
        }

        let gw_url = match client.get_gateway_url().await {
            Ok(u) => u,
            Err(e) => {
                let _ = out_tx.send(DiscordGatewayUpdate::Disconnected(e.clone()));
                tokio::select! {
                    _ = sleep(Duration::from_secs(backoff_secs)) => {}
                    _ = stop_rx.changed() => { if *stop_rx.borrow() { break; } }
                }
                backoff_secs = (backoff_secs * 2).min(60);
                continue;
            }
        };

        let ws_res = connect_async(&gw_url).await;
        let (ws_stream, _) = match ws_res {
            Ok(pair) => pair,
            Err(e) => {
                let _ = out_tx.send(DiscordGatewayUpdate::Disconnected(format!(
                    "Gateway connect error: {}",
                    e
                )));
                tokio::select! {
                    _ = sleep(Duration::from_secs(backoff_secs)) => {}
                    _ = stop_rx.changed() => { if *stop_rx.borrow() { break; } }
                }
                backoff_secs = (backoff_secs * 2).min(60);
                continue;
            }
        };

        backoff_secs = 2;
        let (mut write, mut read) = ws_stream.split();
        let mut heartbeat_interval_ms = 41250u64;
        let mut seq: Option<u64> = None;
        let mut our_bot_id = String::new();
        let mut identified = false;

        // Wait for Hello (op 10) first
        let mut heartbeat_timer = tokio::time::interval(Duration::from_millis(heartbeat_interval_ms));
        heartbeat_timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

        loop {
            tokio::select! {
                _ = stop_rx.changed() => {
                    if *stop_rx.borrow() {
                        let _ = write.close().await;
                        return;
                    }
                }
                _ = heartbeat_timer.tick() => {
                    if identified {
                        let hb = json!({ "op": 1, "d": seq });
                        if write.send(Message::Text(hb.to_string().into())).await.is_err() {
                            break;
                        }
                    }
                }
                msg = read.next() => {
                    let Some(msg_res) = msg else { break; };
                    let Ok(ws_msg) = msg_res else { break; };
                    let text = match ws_msg {
                        Message::Text(t) => t.to_string(),
                        Message::Close(_) => break,
                        Message::Ping(p) => {
                            let _ = write.send(Message::Pong(p)).await;
                            continue;
                        }
                        _ => continue,
                    };

                    let Ok(val) = serde_json::from_str::<Value>(&text) else { continue; };
                    if let Some(s) = val.get("s").and_then(|v| v.as_u64()) {
                        seq = Some(s);
                    }
                    let op = val.get("op").and_then(|v| v.as_u64()).unwrap_or(999);
                    let t = val.get("t").and_then(|v| v.as_str()).unwrap_or("");
                    let d = val.get("d");

                    match op {
                        10 => {
                            // Hello
                            if let Some(iv) = d.and_then(|x| x.get("heartbeat_interval")).and_then(|v| v.as_u64()) {
                                heartbeat_interval_ms = iv.max(5000);
                                heartbeat_timer = tokio::time::interval(Duration::from_millis(heartbeat_interval_ms));
                                heartbeat_timer.tick().await;
                            }
                            let identify = json!({
                                "op": 2,
                                "d": {
                                    "token": client.auth_header(),
                                    "intents": 33281, // GUILDS | GUILD_MESSAGES | MESSAGE_CONTENT
                                    "properties": {
                                        "os": std::env::consts::OS,
                                        "browser": "discord-stoat-relay",
                                        "device": "discord-stoat-relay"
                                    }
                                }
                            });
                            if write.send(Message::Text(identify.to_string().into())).await.is_err() {
                                break;
                            }
                            identified = true;
                        }
                        1 => {
                            // Heartbeat request
                            let hb = json!({ "op": 1, "d": seq });
                            let _ = write.send(Message::Text(hb.to_string().into())).await;
                        }
                        7 | 9 => {
                            // Reconnect or Invalid Session
                            let _ = out_tx.send(DiscordGatewayUpdate::Log(format!("Discord gateway requested reconnect (op {})", op)));
                            break;
                        }
                        0 => {
                            if t == "READY" {
                                if let Some(user) = d.and_then(|x| x.get("user")) {
                                    our_bot_id = user.get("id").and_then(|v| v.as_str()).unwrap_or("").to_string();
                                    let uname = user
                                        .get("global_name")
                                        .and_then(|v| v.as_str())
                                        .or_else(|| user.get("username").and_then(|v| v.as_str()))
                                        .unwrap_or("DiscordBot")
                                        .to_string();
                                    let _ = out_tx.send(DiscordGatewayUpdate::Connected {
                                        bot_id: our_bot_id.clone(),
                                        bot_name: uname,
                                    });
                                }
                            } else if t == "MESSAGE_CREATE" {
                                if let Some(msg_data) = d {
                                    if let Some(parsed) = parse_discord_message(msg_data, &our_bot_id, &client).await {
                                        let _ = out_tx.send(DiscordGatewayUpdate::Message(parsed));
                                    }
                                }
                            } else if t == "MESSAGE_UPDATE" {
                                if let Some(msg_data) = d {
                                    let is_real_edit = msg_data
                                        .get("edited_timestamp")
                                        .and_then(|v| v.as_str())
                                        .is_some();
                                    let author_id = msg_data
                                        .get("author")
                                        .and_then(|a| a.get("id"))
                                        .and_then(|v| v.as_str())
                                        .unwrap_or("");
                                    let mut skip = !our_bot_id.is_empty() && author_id == our_bot_id;
                                    if !skip {
                                        if let Some(wh_id) = msg_data.get("webhook_id").and_then(|v| v.as_str()) {
                                            let known = client.known_webhook_ids.lock().await;
                                            if known.contains(wh_id) {
                                                skip = true;
                                            }
                                        }
                                    }
                                    if is_real_edit && !skip {
                                        if let (Some(id), Some(channel_id), Some(content)) = (
                                            msg_data.get("id").and_then(|v| v.as_str()),
                                            msg_data.get("channel_id").and_then(|v| v.as_str()),
                                            msg_data.get("content").and_then(|v| v.as_str()),
                                        ) {
                                            let _ = out_tx.send(DiscordGatewayUpdate::MessageEdited {
                                                id: id.to_string(),
                                                channel_id: channel_id.to_string(),
                                                content: content.to_string(),
                                            });
                                        }
                                    }
                                }
                            } else if t == "MESSAGE_DELETE" {
                                if let Some(del) = d {
                                    if let (Some(id), Some(channel_id)) = (
                                        del.get("id").and_then(|v| v.as_str()),
                                        del.get("channel_id").and_then(|v| v.as_str()),
                                    ) {
                                        let _ = out_tx.send(DiscordGatewayUpdate::MessagesDeleted {
                                            channel_id: channel_id.to_string(),
                                            message_ids: vec![id.to_string()],
                                        });
                                    }
                                }
                            } else if t == "MESSAGE_DELETE_BULK" {
                                if let Some(del) = d {
                                    if let (Some(channel_id), Some(arr)) = (
                                        del.get("channel_id").and_then(|v| v.as_str()),
                                        del.get("ids").and_then(|v| v.as_array()),
                                    ) {
                                        let ids: Vec<String> = arr
                                            .iter()
                                            .filter_map(|v| v.as_str().map(|s| s.to_string()))
                                            .collect();
                                        if !ids.is_empty() {
                                            let _ = out_tx.send(DiscordGatewayUpdate::MessagesDeleted {
                                                channel_id: channel_id.to_string(),
                                                message_ids: ids,
                                            });
                                        }
                                    }
                                }
                            } else if t == "THREAD_CREATE" {
                                if let Some(th) = d {
                                    if let (Some(id), Some(guild_id)) = (
                                        th.get("id").and_then(|v| v.as_str()),
                                        th.get("guild_id").and_then(|v| v.as_str()),
                                    ) {
                                        let name = th.get("name").and_then(|v| v.as_str()).unwrap_or("thread").to_string();
                                        let kind = th.get("type").and_then(|v| v.as_u64()).unwrap_or(11) as u8;
                                        let parent_id = th.get("parent_id").and_then(|v| v.as_str()).map(|s| s.to_string());
                                        let item = DiscordChannelItem {
                                            id: id.to_string(),
                                            name,
                                            kind,
                                            parent_id,
                                            parent_name: Some("Forum/Parent".to_string()),
                                            is_thread: true,
                                            is_forum_thread: true,
                                            archived: false,
                                        };
                                        let _ = out_tx.send(DiscordGatewayUpdate::ThreadCreated {
                                            guild_id: guild_id.to_string(),
                                            channel: item,
                                        });
                                    }
                                }
                            }
                        }
                        _ => {}
                    }
                }
            }
        }

        let _ = out_tx.send(DiscordGatewayUpdate::Disconnected(
            "Discord connection lost; reconnecting...".to_string(),
        ));
        tokio::select! {
            _ = sleep(Duration::from_secs(backoff_secs)) => {}
            _ = stop_rx.changed() => { if *stop_rx.borrow() { break; } }
        }
        backoff_secs = (backoff_secs * 2).min(60);
    }
}

async fn parse_discord_message(
    msg: &Value,
    our_bot_id: &str,
    client: &DiscordClient,
) -> Option<DiscordInboundMessage> {
    let author = msg.get("author")?;
    let author_id = author.get("id").and_then(|v| v.as_str())?;

    // Loop protection 1: ignore our own bot user
    if !our_bot_id.is_empty() && author_id == our_bot_id {
        return None;
    }

    // Loop protection 2: ignore our own managed relay webhooks
    if let Some(wh_id) = msg.get("webhook_id").and_then(|v| v.as_str()) {
        let known = client.known_webhook_ids.lock().await;
        if known.contains(wh_id) {
            return None;
        }
    }

    // Also skip system/empty bot webhook echoes named StoatRelay if webhook wasn't cached yet
    if author.get("bot").and_then(|v| v.as_bool()).unwrap_or(false)
        && msg.get("webhook_id").is_some()
        && msg.get("application_id").and_then(|v| v.as_str()) == Some(our_bot_id)
    {
        return None;
    }

    let id = msg.get("id").and_then(|v| v.as_str())?.to_string();
    let channel_id = msg.get("channel_id").and_then(|v| v.as_str())?.to_string();
    let guild_id = msg
        .get("guild_id")
        .and_then(|v| v.as_str())
        .map(|s| s.to_string());

    let member = msg.get("member");
    let author_name = member
        .and_then(|m| m.get("nick"))
        .and_then(|v| v.as_str())
        .or_else(|| author.get("global_name").and_then(|v| v.as_str()))
        .or_else(|| author.get("username").and_then(|v| v.as_str()))
        .unwrap_or("Discord User")
        .to_string();

    let member_avatar = member
        .and_then(|m| m.get("avatar"))
        .and_then(|v| v.as_str());
    let user_avatar = author.get("avatar").and_then(|v| v.as_str());

    let author_avatar_url = if let (Some(gid), Some(mav)) = (guild_id.as_deref(), member_avatar) {
        let ext = if mav.starts_with("a_") { "gif" } else { "png" };
        Some(format!(
            "https://cdn.discordapp.com/guilds/{}/users/{}/avatars/{}.{}?size=256",
            gid, author_id, mav, ext
        ))
    } else if let Some(uav) = user_avatar {
        let ext = if uav.starts_with("a_") { "gif" } else { "png" };
        Some(format!(
            "https://cdn.discordapp.com/avatars/{}/{}.{}?size=256",
            author_id, uav, ext
        ))
    } else {
        Some("https://cdn.discordapp.com/embed/avatars/0.png".to_string())
    };

    let content = msg
        .get("content")
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_string();

    let mut attachments = Vec::new();
    if let Some(arr) = msg.get("attachments").and_then(|v| v.as_array()) {
        for att in arr {
            let Some(url) = att.get("url").and_then(|v| v.as_str()) else {
                continue;
            };
            let filename = att
                .get("filename")
                .and_then(|v| v.as_str())
                .unwrap_or("attachment")
                .to_string();
            let content_type = att
                .get("content_type")
                .and_then(|v| v.as_str())
                .map(|s| s.to_string());
            let size = att.get("size").and_then(|v| v.as_u64()).unwrap_or(0);
            attachments.push(DiscordAttachmentMeta {
                filename,
                url: url.to_string(),
                content_type,
                size,
            });
        }
    }

    if content.trim().is_empty() && attachments.is_empty() {
        return None;
    }

    let timestamp_ms = parse_discord_timestamp_ms(msg)
        .unwrap_or_else(|| chrono::Utc::now().timestamp_millis());

    Some(DiscordInboundMessage {
        id,
        channel_id,
        guild_id,
        author_name,
        author_avatar_url,
        content,
        attachments,
        timestamp_ms,
    })
}

pub fn parse_discord_timestamp_ms(msg: &Value) -> Option<i64> {
    if let Some(ts_str) = msg.get("timestamp").and_then(|v| v.as_str()) {
        if let Ok(dt) = DateTime::parse_from_rfc3339(ts_str) {
            return Some(dt.timestamp_millis());
        }
    }
    if let Some(id_str) = msg.get("id").and_then(|v| v.as_str()) {
        if let Ok(snowflake) = id_str.parse::<u64>() {
            return Some(((snowflake >> 22) + 1_420_070_400_000) as i64);
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_discord_timestamp_rfc3339_and_snowflake() {
        let m1 = json!({
            "id": "175928847299117063",
            "timestamp": "2016-04-30T11:18:25.796000+00:00"
        });
        assert_eq!(parse_discord_timestamp_ms(&m1), Some(1462015105796));

        let m2 = json!({
            "id": "175928847299117063"
        });
        assert_eq!(parse_discord_timestamp_ms(&m2), Some(1462015105796));
    }
}
