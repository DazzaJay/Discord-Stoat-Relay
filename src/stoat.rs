use crate::models::{DownloadedAttachment, StoatChannelItem, StoatServer};
use chrono::DateTime;
use futures_util::{SinkExt, StreamExt};
use reqwest::multipart::{Form, Part};
use reqwest::{Client, RequestBuilder, Response};
use serde::Deserialize;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::{mpsc, watch, Mutex};
use tokio::time::{sleep, Duration};
use tokio_tungstenite::{connect_async, tungstenite::Message};

#[derive(Debug, Clone)]
pub struct StoatAttachmentMeta {
    #[allow(dead_code)]
    pub id: String,
    pub filename: String,
    pub content_type: Option<String>,
    #[allow(dead_code)]
    pub size: u64,
    pub url: String,
}

#[derive(Debug, Clone)]
pub struct StoatInboundMessage {
    pub id: String,
    pub channel_id: String,
    pub author_name: String,
    pub author_avatar_url: Option<String>,
    pub content: String,
    pub attachments: Vec<StoatAttachmentMeta>,
    pub timestamp_ms: i64,
}

#[derive(Debug, Clone)]
pub struct StoatSentInfo {
    pub message_ids: Vec<String>,
    pub fallback_prefixed: bool,
    pub warning_note: Option<String>,
}

#[derive(Debug, Clone)]
struct CachedStoatUser {
    display_name: String,
    avatar_url: Option<String>,
}

#[derive(Debug, Deserialize)]
struct AutumnUploadResp {
    id: String,
}

#[derive(Clone)]
pub struct StoatClient {
    http: Client,
    token: String,
    api_url: String,
    autumn_url: Arc<Mutex<String>>,
    ws_url: Arc<Mutex<String>>,
    user_cache: Arc<Mutex<HashMap<String, CachedStoatUser>>>,
    channel_server_map: Arc<Mutex<HashMap<String, String>>>,
}

impl StoatClient {
    pub fn new(token: String, api_url: String) -> Self {
        let http = Client::builder()
            .user_agent("DiscordStoatRelay/0.1")
            .build()
            .unwrap_or_else(|_| Client::new());
        let cleaned_api = api_url.trim().trim_end_matches('/').to_string();
        let cleaned_api = if cleaned_api.is_empty() {
            "https://api.stoat.chat".to_string()
        } else {
            cleaned_api
        };
        Self {
            http,
            token: token.trim().to_string(),
            api_url: cleaned_api,
            autumn_url: Arc::new(Mutex::new("https://cdn.stoatusercontent.com".to_string())),
            ws_url: Arc::new(Mutex::new("wss://events.stoat.chat".to_string())),
            user_cache: Arc::new(Mutex::new(HashMap::new())),
            channel_server_map: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    pub async fn discover(&self) -> Result<(String, String), String> {
        let resp = self
            .http
            .get(format!("{}/", self.api_url))
            .send()
            .await
            .map_err(|e| format!("Stoat API discovery failed: {}", e))?;

        if !resp.status().is_success() {
            let status = resp.status();
            let text = resp.text().await.unwrap_or_default();
            return Err(format!("Stoat root returned {}: {}", status, text));
        }

        let val: Value = resp
            .json()
            .await
            .map_err(|e| format!("Failed parsing Stoat root JSON: {}", e))?;

        let ws = val
            .get("ws")
            .and_then(|v| v.as_str())
            .unwrap_or("wss://events.stoat.chat")
            .trim_end_matches('/')
            .to_string();

        let autumn = val
            .get("features")
            .and_then(|f| f.get("autumn"))
            .and_then(|a| a.get("url"))
            .and_then(|v| v.as_str())
            .unwrap_or("https://cdn.stoatusercontent.com")
            .trim_end_matches('/')
            .to_string();

        *self.ws_url.lock().await = ws.clone();
        *self.autumn_url.lock().await = autumn.clone();

        Ok((ws, autumn))
    }

    pub async fn get_me(&self) -> Result<(String, String), String> {
        let resp = self
            .http
            .get(format!("{}/users/@me", self.api_url))
            .header("x-bot-token", &self.token)
            .send()
            .await
            .map_err(|e| format!("Stoat /users/@me failed: {}", e))?;

        if !resp.status().is_success() {
            let status = resp.status();
            let text = resp.text().await.unwrap_or_default();
            return Err(format!("Stoat auth failed ({}): {}", status, text));
        }

        let val: Value = resp
            .json()
            .await
            .map_err(|e| format!("Failed parsing Stoat user: {}", e))?;
        let id = val
            .get("_id")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();
        let name = val
            .get("display_name")
            .and_then(|v| v.as_str())
            .or_else(|| val.get("username").and_then(|v| v.as_str()))
            .unwrap_or("StoatBot")
            .to_string();
        Ok((id, name))
    }

    pub async fn autumn_url(&self) -> String {
        self.autumn_url.lock().await.clone()
    }

    async fn send_with_rate_limit<F>(&self, mut make_req: F) -> Result<Response, String>
    where
        F: FnMut() -> RequestBuilder,
    {
        for attempt in 0..6 {
            let resp = make_req()
                .send()
                .await
                .map_err(|e| format!("Stoat HTTP request failed: {}", e))?;

            if resp.status().as_u16() == 429 && attempt < 5 {
                let hdr_wait = resp
                    .headers()
                    .get("retry-after")
                    .and_then(|v| v.to_str().ok())
                    .and_then(|s| s.parse::<f64>().ok());
                let body_text = resp.text().await.unwrap_or_default();
                // Revolt/Stoat JSON retry_after is in milliseconds!
                let body_wait_secs = serde_json::from_str::<Value>(&body_text)
                    .ok()
                    .and_then(|v| v.get("retry_after").and_then(|x| x.as_f64()))
                    .map(|ms| ms / 1000.0);
                let wait_secs = hdr_wait
                    .or(body_wait_secs)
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
                if let Some(val) = reset_after {
                    // Some Stoat servers return ms (>100) or secs
                    let secs = if val > 100.0 { val / 1000.0 } else { val };
                    sleep(Duration::from_secs_f64((secs + 0.05).clamp(0.05, 15.0))).await;
                }
            }

            return Ok(resp);
        }
        Err("Stoat rate limit persisted after retries".to_string())
    }

    pub async fn upload_attachment(&self, att: DownloadedAttachment) -> Result<String, String> {
        let autumn = self.autumn_url().await;
        let url = format!("{}/attachments", autumn);

        let resp = self
            .send_with_rate_limit(|| {
                let part = if let Some(ct) = &att.content_type {
                    Part::bytes(att.bytes.clone())
                        .file_name(att.filename.clone())
                        .mime_str(ct)
                        .unwrap_or_else(|_| {
                            Part::bytes(att.bytes.clone()).file_name(att.filename.clone())
                        })
                } else {
                    Part::bytes(att.bytes.clone()).file_name(att.filename.clone())
                };
                let form = Form::new().part("file", part);
                self.http
                    .post(&url)
                    .header("x-bot-token", &self.token)
                    .multipart(form)
            })
            .await?;

        if !resp.status().is_success() {
            let status = resp.status();
            let text = resp.text().await.unwrap_or_default();
            return Err(format!("Autumn upload error ({}): {}", status, text));
        }

        let parsed: AutumnUploadResp = resp
            .json()
            .await
            .map_err(|e| format!("Failed parsing Autumn response: {}", e))?;
        Ok(parsed.id)
    }

    pub async fn send_relayed_message(
        &self,
        channel_id: &str,
        author_name: &str,
        avatar_url: Option<&str>,
        content: &str,
        attachments: Vec<DownloadedAttachment>,
    ) -> Result<StoatSentInfo, String> {
        let mut attachment_ids = Vec::new();
        for att in attachments {
            let id = self.upload_attachment(att).await?;
            attachment_ids.push(id);
        }

        let masq_name: String = author_name.trim().chars().take(32).collect();
        let masq_name = if masq_name.is_empty() {
            "Discord User".to_string()
        } else {
            masq_name
        };

        let mut masq = json!({ "name": masq_name });
        if let Some(av) = avatar_url {
            let trimmed: String = av.trim().chars().take(256).collect();
            if !trimmed.is_empty() {
                masq["avatar"] = json!(trimmed);
            }
        }

        let chunks = split_chunks(content, 1950);
        let mut first = true;
        let mut pending_ids = attachment_ids;
        let mut warning_note: Option<String> = None;
        let mut created_ids: Vec<String> = Vec::new();
        let mut fallback_prefixed = false;

        for chunk in chunks {
            let ids_now = if first {
                first = false;
                std::mem::take(&mut pending_ids)
            } else {
                Vec::new()
            };

            if chunk.trim().is_empty() && ids_now.is_empty() {
                continue;
            }

            let mut body = json!({
                "masquerade": masq,
            });
            if !chunk.is_empty() {
                body["content"] = json!(chunk);
            }
            if !ids_now.is_empty() {
                body["attachments"] = json!(ids_now);
            }

            let url = format!("{}/channels/{}/messages", self.api_url, channel_id);
            let resp = self
                .send_with_rate_limit(|| {
                    self.http
                        .post(&url)
                        .header("x-bot-token", &self.token)
                        .json(&body)
                })
                .await?;

            if resp.status().as_u16() == 403 {
                // Retry without masquerade if bot lacks Masquerade permission
                fallback_prefixed = true;
                let fallback_content = if chunk.is_empty() {
                    format!("**{}**:", author_name)
                } else {
                    format!("**{}**: {}", author_name, chunk)
                };
                let mut fb_body = json!({ "content": fallback_content });
                if let Some(atts) = body.get("attachments") {
                    fb_body["attachments"] = atts.clone();
                }
                let fb_resp = self
                    .send_with_rate_limit(|| {
                        self.http
                            .post(&url)
                            .header("x-bot-token", &self.token)
                            .json(&fb_body)
                    })
                    .await?;
                if !fb_resp.status().is_success() {
                    let st = fb_resp.status();
                    let tx = fb_resp.text().await.unwrap_or_default();
                    return Err(format!("Stoat send error ({}): {}", st, tx));
                }
                if let Ok(val) = fb_resp.json::<Value>().await {
                    if let Some(mid) = val.get("_id").and_then(|v| v.as_str()) {
                        created_ids.push(mid.to_string());
                    }
                }
                warning_note = Some(
                    "Stoat bot lacks Masquerade permission in that channel; sent with name prefix instead"
                        .to_string(),
                );
            } else if !resp.status().is_success() {
                let st = resp.status();
                let tx = resp.text().await.unwrap_or_default();
                return Err(format!("Stoat send error ({}): {}", st, tx));
            } else if let Ok(val) = resp.json::<Value>().await {
                if let Some(mid) = val.get("_id").and_then(|v| v.as_str()) {
                    created_ids.push(mid.to_string());
                }
            }
        }

        Ok(StoatSentInfo {
            message_ids: created_ids,
            fallback_prefixed,
            warning_note,
        })
    }

    pub async fn edit_relayed_message(
        &self,
        channel_id: &str,
        message_ids: &[String],
        author_name: &str,
        fallback_prefixed: bool,
        new_content: &str,
    ) -> Result<(), String> {
        let chunks = split_chunks(new_content, 1950);
        for (idx, msg_id) in message_ids.iter().enumerate() {
            let chunk_text = chunks.get(idx).map(|s| s.as_str()).unwrap_or("");
            if idx > 0 && chunk_text.trim().is_empty() {
                let _ = self.delete_message(channel_id, msg_id).await;
                continue;
            }
            let final_text = if fallback_prefixed {
                if chunk_text.is_empty() {
                    format!("**{}**:", author_name)
                } else {
                    format!("**{}**: {}", author_name, chunk_text)
                }
            } else {
                chunk_text.to_string()
            };

            let url = format!(
                "{}/channels/{}/messages/{}",
                self.api_url, channel_id, msg_id
            );
            let payload = json!({ "content": final_text });
            let resp = self
                .send_with_rate_limit(|| {
                    self.http
                        .patch(&url)
                        .header("x-bot-token", &self.token)
                        .json(&payload)
                })
                .await?;
            if !resp.status().is_success() {
                let st = resp.status();
                let tx = resp.text().await.unwrap_or_default();
                return Err(format!("Stoat edit error ({}): {}", st, tx));
            }
        }
        Ok(())
    }

    pub async fn delete_message(&self, channel_id: &str, message_id: &str) -> Result<(), String> {
        let url = format!(
            "{}/channels/{}/messages/{}",
            self.api_url, channel_id, message_id
        );
        let resp = self
            .send_with_rate_limit(|| {
                self.http
                    .delete(&url)
                    .header("x-bot-token", &self.token)
            })
            .await?;
        if resp.status().is_success() || resp.status().as_u16() == 404 {
            Ok(())
        } else {
            let st = resp.status();
            let tx = resp.text().await.unwrap_or_default();
            Err(format!("Stoat delete error ({}): {}", st, tx))
        }
    }

    pub async fn fetch_messages_since(
        &self,
        channel_id: &str,
        after_ts_ms: i64,
        our_bot_id: &str,
    ) -> Result<Vec<StoatInboundMessage>, String> {
        let autumn_base = self.autumn_url().await;
        let mut collected: Vec<StoatInboundMessage> = Vec::new();
        let mut before_id: Option<String> = None;

        for page in 0..20 {
            if page > 0 {
                sleep(Duration::from_millis(300)).await;
            }
            let mut url = format!(
                "{}/channels/{}/messages?limit=100&sort=Latest",
                self.api_url, channel_id
            );
            if let Some(ref bid) = before_id {
                url.push_str(&format!("&before={}", bid));
            }

            let resp = self
                .send_with_rate_limit(|| {
                    self.http
                        .get(&url)
                        .header("x-bot-token", &self.token)
                })
                .await?;

            if !resp.status().is_success() {
                let st = resp.status();
                let tx = resp.text().await.unwrap_or_default();
                return Err(format!("Stoat history fetch error ({}): {}", st, tx));
            }

            let val: Value = resp
                .json()
                .await
                .map_err(|e| format!("Failed parsing Stoat history JSON: {}", e))?;

            let msgs: Vec<Value> = if let Some(arr) = val.as_array() {
                arr.clone()
            } else if let Some(arr) = val.get("messages").and_then(|v| v.as_array()) {
                arr.clone()
            } else {
                Vec::new()
            };

            if msgs.is_empty() {
                break;
            }

            let mut reached_cutoff = false;
            let mut oldest_id_in_page: Option<String> = None;

            for m in &msgs {
                if let Some(id_str) = m.get("_id").and_then(|v| v.as_str()) {
                    oldest_id_in_page = Some(id_str.to_string());
                }
                let ts_ms = parse_stoat_timestamp_ms(m).unwrap_or(0);
                if ts_ms <= after_ts_ms {
                    reached_cutoff = true;
                    continue;
                }
                if let Some(parsed) = parse_stoat_message(m, self, &autumn_base, our_bot_id).await {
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
            .map_err(|e| format!("Stoat attachment download failed: {}", e))?;
        if !resp.status().is_success() {
            return Err(format!("Stoat download HTTP {}", resp.status()));
        }
        let bytes = resp
            .bytes()
            .await
            .map_err(|e| format!("Failed reading Stoat attachment bytes: {}", e))?;
        Ok(bytes.to_vec())
    }

    async fn resolve_author(&self, user_id: &str, channel_id: &str) -> CachedStoatUser {
        let autumn = self.autumn_url().await;

        // Check server member nickname/avatar first if we know the server
        let server_id = {
            let map = self.channel_server_map.lock().await;
            map.get(channel_id).cloned()
        };

        if let Some(sid) = server_id {
            if let Ok(resp) = self
                .http
                .get(format!("{}/servers/{}/members/{}", self.api_url, sid, user_id))
                .header("x-bot-token", &self.token)
                .send()
                .await
            {
                if resp.status().is_success() {
                    if let Ok(member) = resp.json::<Value>().await {
                        let nick = member
                            .get("nickname")
                            .and_then(|v| v.as_str())
                            .map(|s| s.to_string());
                        let m_avatar = member
                            .get("avatar")
                            .and_then(|a| a.get("_id"))
                            .and_then(|v| v.as_str())
                            .map(|id| format!("{}/avatars/{}", autumn, id));

                        let base_user = self.resolve_base_user(user_id).await;
                        return CachedStoatUser {
                            display_name: nick.unwrap_or(base_user.display_name),
                            avatar_url: m_avatar.or(base_user.avatar_url),
                        };
                    }
                }
            }
        }

        self.resolve_base_user(user_id).await
    }

    async fn resolve_base_user(&self, user_id: &str) -> CachedStoatUser {
        {
            let cache = self.user_cache.lock().await;
            if let Some(u) = cache.get(user_id) {
                return u.clone();
            }
        }

        let autumn = self.autumn_url().await;
        if let Ok(resp) = self
            .http
            .get(format!("{}/users/{}", self.api_url, user_id))
            .header("x-bot-token", &self.token)
            .send()
            .await
        {
            if resp.status().is_success() {
                if let Ok(val) = resp.json::<Value>().await {
                    let parsed = parse_stoat_user_value(&val, &autumn);
                    let mut cache = self.user_cache.lock().await;
                    cache.insert(user_id.to_string(), parsed.clone());
                    return parsed;
                }
            }
        }

        CachedStoatUser {
            display_name: "Stoat User".to_string(),
            avatar_url: None,
        }
    }
}

fn parse_stoat_user_value(val: &Value, autumn_url: &str) -> CachedStoatUser {
    let display_name = val
        .get("display_name")
        .and_then(|v| v.as_str())
        .or_else(|| val.get("username").and_then(|v| v.as_str()))
        .unwrap_or("Stoat User")
        .to_string();

    let avatar_url = val
        .get("avatar")
        .and_then(|a| a.get("_id"))
        .and_then(|v| v.as_str())
        .map(|id| format!("{}/avatars/{}", autumn_url, id));

    CachedStoatUser {
        display_name,
        avatar_url,
    }
}

fn split_chunks(content: &str, max_len: usize) -> Vec<String> {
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

pub enum StoatWsUpdate {
    Connected {
        bot_id: String,
        bot_name: String,
    },
    Disconnected(String),
    ReadyData {
        servers: Vec<StoatServer>,
        channels: Vec<StoatChannelItem>,
    },
    Message(StoatInboundMessage),
    MessageEdited {
        id: String,
        channel_id: String,
        content: String,
    },
    MessagesDeleted {
        channel_id: String,
        message_ids: Vec<String>,
    },
    Log(String),
}

pub fn build_stoat_ws_url(ws_base: &str) -> String {
    let trimmed = ws_base.trim().trim_end_matches('/');
    format!("{}/?version=1&format=json", trimmed)
}

fn format_ws_connect_error(ws_url: &str, err: &tokio_tungstenite::tungstenite::Error) -> String {
    use tokio_tungstenite::tungstenite::Error as WsErr;
    match err {
        WsErr::Http(resp) => {
            let status = resp.status();
            let body = resp
                .body()
                .as_ref()
                .map(|b| String::from_utf8_lossy(b).trim().to_string())
                .filter(|s| !s.is_empty())
                .unwrap_or_else(|| "<empty body>".to_string());
            let server_hdr = resp
                .headers()
                .get("server")
                .and_then(|v| v.to_str().ok())
                .unwrap_or("unknown");
            format!(
                "Stoat WS connect error for {} -> HTTP {} (server: {}, body: {})",
                ws_url, status, server_hdr, body
            )
        }
        other => format!("Stoat WS connect error for {} -> {}", ws_url, other),
    }
}

pub async fn run_stoat_ws(
    client: StoatClient,
    bot_id: String,
    bot_name: String,
    mut stop_rx: watch::Receiver<bool>,
    out_tx: mpsc::UnboundedSender<StoatWsUpdate>,
) {
    let mut backoff_secs = 2u64;

    loop {
        if *stop_rx.borrow() {
            break;
        }

        let (ws_base, autumn_base) = match client.discover().await {
            Ok(pair) => pair,
            Err(e) => {
                let _ = out_tx.send(StoatWsUpdate::Disconnected(e));
                tokio::select! {
                    _ = sleep(Duration::from_secs(backoff_secs)) => {}
                    _ = stop_rx.changed() => { if *stop_rx.borrow() { break; } }
                }
                backoff_secs = (backoff_secs * 2).min(60);
                continue;
            }
        };

        let ws_full = build_stoat_ws_url(&ws_base);
        let _ = out_tx.send(StoatWsUpdate::Log(format!(
            "Discovered Stoat endpoints (ws: {}, autumn: {}), connecting...",
            ws_full, autumn_base
        )));

        let ws_res = connect_async(&ws_full).await;
        let (ws_stream, resp) = match ws_res {
            Ok(pair) => pair,
            Err(e) => {
                let detail = format_ws_connect_error(&ws_full, &e);
                let _ = out_tx.send(StoatWsUpdate::Disconnected(detail));
                tokio::select! {
                    _ = sleep(Duration::from_secs(backoff_secs)) => {}
                    _ = stop_rx.changed() => { if *stop_rx.borrow() { break; } }
                }
                backoff_secs = (backoff_secs * 2).min(60);
                continue;
            }
        };

        let _ = out_tx.send(StoatWsUpdate::Log(format!(
            "Stoat WebSocket handshake succeeded ({}), sending Authenticate...",
            resp.status()
        )));

        backoff_secs = 2;
        let (mut write, mut read) = ws_stream.split();

        let auth_pkt = json!({
            "type": "Authenticate",
            "token": client.token,
        });
        if let Err(e) = write
            .send(Message::Text(auth_pkt.to_string().into()))
            .await
        {
            let _ = out_tx.send(StoatWsUpdate::Disconnected(format!(
                "Failed sending Stoat Authenticate packet: {}",
                e
            )));
            continue;
        }

        let mut ping_timer = tokio::time::interval(Duration::from_secs(20));
        ping_timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

        let mut cached_servers: Vec<StoatServer> = Vec::new();
        let mut cached_channels: Vec<StoatChannelItem> = Vec::new();
        let disconnect_reason;

        loop {
            tokio::select! {
                _ = stop_rx.changed() => {
                    if *stop_rx.borrow() {
                        let _ = write.close().await;
                        return;
                    }
                }
                _ = ping_timer.tick() => {
                    let ping_pkt = json!({ "type": "Ping", "data": 0 });
                    if let Err(e) = write.send(Message::Text(ping_pkt.to_string().into())).await {
                        disconnect_reason = format!("Stoat WS ping send failed: {}", e);
                        break;
                    }
                }
                msg = read.next() => {
                    let Some(msg_res) = msg else {
                        disconnect_reason = "Stoat WS stream ended (EOF)".to_string();
                        break;
                    };
                    let ws_msg = match msg_res {
                        Ok(m) => m,
                        Err(e) => {
                            disconnect_reason = format!("Stoat WS read error: {}", e);
                            break;
                        }
                    };
                    let text = match ws_msg {
                        Message::Text(t) => t.to_string(),
                        Message::Close(frame) => {
                            disconnect_reason = match frame {
                                Some(cf) => format!("Stoat WS closed ({}: {})", cf.code, cf.reason),
                                None => "Stoat WS closed without close frame".to_string(),
                            };
                            break;
                        }
                        Message::Ping(p) => {
                            let _ = write.send(Message::Pong(p)).await;
                            continue;
                        }
                        _ => continue,
                    };

                    let Ok(val) = serde_json::from_str::<Value>(&text) else { continue; };
                    let evt_type = val.get("type").and_then(|v| v.as_str()).unwrap_or("");

                    match evt_type {
                        "Authenticated" => {
                            let _ = out_tx.send(StoatWsUpdate::Connected {
                                bot_id: bot_id.clone(),
                                bot_name: bot_name.clone(),
                            });
                        }
                        "Ready" => {
                            // Cache users from Ready
                            if let Some(users) = val.get("users").and_then(|v| v.as_array()) {
                                let mut ucache = client.user_cache.lock().await;
                                for u in users {
                                    if let Some(uid) = u.get("_id").and_then(|v| v.as_str()) {
                                        ucache.insert(uid.to_string(), parse_stoat_user_value(u, &autumn_base));
                                    }
                                }
                            }

                            cached_servers.clear();
                            if let Some(servers) = val.get("servers").and_then(|v| v.as_array()) {
                                for s in servers {
                                    if let (Some(id), Some(name)) = (
                                        s.get("_id").and_then(|v| v.as_str()),
                                        s.get("name").and_then(|v| v.as_str()),
                                    ) {
                                        cached_servers.push(StoatServer {
                                            id: id.to_string(),
                                            name: name.to_string(),
                                        });
                                    }
                                }
                                cached_servers.sort_by(|a, b| a.name.to_lowercase().cmp(&b.name.to_lowercase()));
                            }

                            cached_channels.clear();
                            let mut ch_srv_map = client.channel_server_map.lock().await;
                            if let Some(channels) = val.get("channels").and_then(|v| v.as_array()) {
                                for c in channels {
                                    let ctype = c.get("channel_type").and_then(|v| v.as_str()).unwrap_or("");
                                    if ctype != "TextChannel" {
                                        continue;
                                    }
                                    let Some(id) = c.get("_id").and_then(|v| v.as_str()) else { continue; };
                                    let name = c.get("name").and_then(|v| v.as_str()).unwrap_or("channel").to_string();
                                    let server_id = c.get("server").and_then(|v| v.as_str()).map(|s| s.to_string());
                                    if let Some(sid) = &server_id {
                                        ch_srv_map.insert(id.to_string(), sid.clone());
                                    }
                                    cached_channels.push(StoatChannelItem {
                                        id: id.to_string(),
                                        server_id,
                                        name,
                                        channel_type: ctype.to_string(),
                                    });
                                }
                            }
                            drop(ch_srv_map);

                            cached_channels.sort_by(|a, b| a.name.to_lowercase().cmp(&b.name.to_lowercase()));

                            let _ = out_tx.send(StoatWsUpdate::ReadyData {
                                servers: cached_servers.clone(),
                                channels: cached_channels.clone(),
                            });
                        }
                        "ServerCreate" => {
                            if let Some(id) = val.get("id").and_then(|v| v.as_str()) {
                                let name = val
                                    .get("server")
                                    .and_then(|s| s.get("name"))
                                    .and_then(|v| v.as_str())
                                    .unwrap_or("Server")
                                    .to_string();
                                if !cached_servers.iter().any(|s| s.id == id) {
                                    cached_servers.push(StoatServer {
                                        id: id.to_string(),
                                        name,
                                    });
                                    cached_servers.sort_by(|a, b| a.name.to_lowercase().cmp(&b.name.to_lowercase()));
                                    let _ = out_tx.send(StoatWsUpdate::ReadyData {
                                        servers: cached_servers.clone(),
                                        channels: cached_channels.clone(),
                                    });
                                }
                            }
                        }
                        "ChannelCreate" => {
                            let ctype = val.get("channel_type").and_then(|v| v.as_str()).unwrap_or("");
                            if ctype == "TextChannel" {
                                if let Some(id) = val.get("_id").and_then(|v| v.as_str()) {
                                    let name = val.get("name").and_then(|v| v.as_str()).unwrap_or("channel").to_string();
                                    let server_id = val.get("server").and_then(|v| v.as_str()).map(|s| s.to_string());
                                    if let Some(sid) = &server_id {
                                        client.channel_server_map.lock().await.insert(id.to_string(), sid.clone());
                                    }
                                    if !cached_channels.iter().any(|c| c.id == id) {
                                        cached_channels.push(StoatChannelItem {
                                            id: id.to_string(),
                                            server_id,
                                            name,
                                            channel_type: ctype.to_string(),
                                        });
                                        let _ = out_tx.send(StoatWsUpdate::ReadyData {
                                            servers: cached_servers.clone(),
                                            channels: cached_channels.clone(),
                                        });
                                    }
                                }
                            }
                        }
                        "Message" => {
                            if let Some(parsed) = parse_stoat_message(&val, &client, &autumn_base, &bot_id).await {
                                let _ = out_tx.send(StoatWsUpdate::Message(parsed));
                            }
                        }
                        "MessageUpdate" => {
                            if let (Some(msg_id), Some(channel_id)) = (
                                val.get("id").and_then(|v| v.as_str()),
                                val.get("channel").and_then(|v| v.as_str()),
                            ) {
                                if let Some(new_content) = val
                                    .get("data")
                                    .and_then(|d| d.get("content"))
                                    .and_then(|v| v.as_str())
                                {
                                    let _ = out_tx.send(StoatWsUpdate::MessageEdited {
                                        id: msg_id.to_string(),
                                        channel_id: channel_id.to_string(),
                                        content: new_content.to_string(),
                                    });
                                }
                            }
                        }
                        "MessageDelete" => {
                            if let (Some(msg_id), Some(channel_id)) = (
                                val.get("id").and_then(|v| v.as_str()),
                                val.get("channel").and_then(|v| v.as_str()),
                            ) {
                                let _ = out_tx.send(StoatWsUpdate::MessagesDeleted {
                                    channel_id: channel_id.to_string(),
                                    message_ids: vec![msg_id.to_string()],
                                });
                            }
                        }
                        "BulkMessageDelete" => {
                            if let (Some(channel_id), Some(arr)) = (
                                val.get("channel").and_then(|v| v.as_str()),
                                val.get("ids").and_then(|v| v.as_array()),
                            ) {
                                let ids: Vec<String> = arr
                                    .iter()
                                    .filter_map(|v| v.as_str().map(|s| s.to_string()))
                                    .collect();
                                if !ids.is_empty() {
                                    let _ = out_tx.send(StoatWsUpdate::MessagesDeleted {
                                        channel_id: channel_id.to_string(),
                                        message_ids: ids,
                                    });
                                }
                            }
                        }
                        "Error" => {
                            let err = val.get("error").and_then(|v| v.as_str()).unwrap_or("Unknown Stoat WS error");
                            let _ = out_tx.send(StoatWsUpdate::Log(format!("Stoat WS Error packet: {} (raw: {})", err, val)));
                        }
                        _ => {}
                    }
                }
            }
        }

        let _ = out_tx.send(StoatWsUpdate::Disconnected(format!(
            "{} — reconnecting in {}s",
            disconnect_reason, backoff_secs
        )));
        tokio::select! {
            _ = sleep(Duration::from_secs(backoff_secs)) => {}
            _ = stop_rx.changed() => { if *stop_rx.borrow() { break; } }
        }
        backoff_secs = (backoff_secs * 2).min(60);
    }
}

async fn parse_stoat_message(
    val: &Value,
    client: &StoatClient,
    autumn_base: &str,
    our_bot_id: &str,
) -> Option<StoatInboundMessage> {
    let author_id = val.get("author").and_then(|v| v.as_str()).unwrap_or("");
    // Loop protection: ignore messages sent by our own Stoat bot!
    if (!our_bot_id.is_empty() && author_id == our_bot_id) || author_id.is_empty() {
        return None;
    }
    let msg_id = val.get("_id").and_then(|v| v.as_str())?;
    let channel_id = val.get("channel").and_then(|v| v.as_str())?;

    let content = val
        .get("content")
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_string();

    let mut attachments = Vec::new();
    if let Some(atts) = val.get("attachments").and_then(|v| v.as_array()) {
        for att in atts {
            let Some(aid) = att.get("_id").and_then(|v| v.as_str()) else {
                continue;
            };
            let filename = att
                .get("filename")
                .and_then(|v| v.as_str())
                .unwrap_or("file")
                .to_string();
            let content_type = att
                .get("content_type")
                .and_then(|v| v.as_str())
                .map(|s| s.to_string());
            let size = att.get("size").and_then(|v| v.as_u64()).unwrap_or(0);
            let url = format!("{}/attachments/{}/{}", autumn_base, aid, filename);
            attachments.push(StoatAttachmentMeta {
                id: aid.to_string(),
                filename,
                content_type,
                size,
                url,
            });
        }
    }

    if content.trim().is_empty() && attachments.is_empty() {
        return None;
    }

    let resolved = client.resolve_author(author_id, channel_id).await;
    let masq_name = val
        .get("masquerade")
        .and_then(|m| m.get("name"))
        .and_then(|v| v.as_str())
        .map(|s| s.to_string());
    let masq_avatar = val
        .get("masquerade")
        .and_then(|m| m.get("avatar"))
        .and_then(|v| v.as_str())
        .map(|s| s.to_string());

    let timestamp_ms = parse_stoat_timestamp_ms(val)
        .unwrap_or_else(|| chrono::Utc::now().timestamp_millis());

    Some(StoatInboundMessage {
        id: msg_id.to_string(),
        channel_id: channel_id.to_string(),
        author_name: masq_name.unwrap_or(resolved.display_name),
        author_avatar_url: masq_avatar.or(resolved.avatar_url),
        content,
        attachments,
        timestamp_ms,
    })
}

pub fn parse_stoat_timestamp_ms(val: &Value) -> Option<i64> {
    if let Some(ts_str) = val
        .get("created_at")
        .or_else(|| val.get("timestamp"))
        .and_then(|v| v.as_str())
    {
        if let Ok(dt) = DateTime::parse_from_rfc3339(ts_str) {
            return Some(dt.timestamp_millis());
        }
    }
    if let Some(id_str) = val.get("_id").and_then(|v| v.as_str()) {
        return ulid_timestamp_ms(id_str);
    }
    None
}

/// Decode the 48-bit Unix millisecond timestamp from the 10-character Crockford Base32 prefix of a ULID.
pub fn ulid_timestamp_ms(id: &str) -> Option<i64> {
    let bytes = id.as_bytes();
    if bytes.len() < 10 {
        return None;
    }
    let mut ts: u64 = 0;
    for &b in &bytes[0..10] {
        let val = match b.to_ascii_uppercase() {
            b'0' | b'O' => 0,
            b'1' | b'I' | b'L' => 1,
            b'2' => 2,
            b'3' => 3,
            b'4' => 4,
            b'5' => 5,
            b'6' => 6,
            b'7' => 7,
            b'8' => 8,
            b'9' => 9,
            b'A' => 10,
            b'B' => 11,
            b'C' => 12,
            b'D' => 13,
            b'E' => 14,
            b'F' => 15,
            b'G' => 16,
            b'H' => 17,
            b'J' => 18,
            b'K' => 19,
            b'M' => 20,
            b'N' => 21,
            b'P' => 22,
            b'Q' => 23,
            b'R' => 24,
            b'S' => 25,
            b'T' => 26,
            b'V' => 27,
            b'W' => 28,
            b'X' => 29,
            b'Y' => 30,
            b'Z' => 31,
            _ => return None,
        };
        ts = (ts << 5) | val;
    }
    Some(ts as i64)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_build_stoat_ws_url_always_has_root_slash() {
        assert_eq!(
            build_stoat_ws_url("wss://events.stoat.chat"),
            "wss://events.stoat.chat/?version=1&format=json"
        );
        assert_eq!(
            build_stoat_ws_url("wss://events.stoat.chat/"),
            "wss://events.stoat.chat/?version=1&format=json"
        );
        assert_eq!(
            build_stoat_ws_url("  wss://ws.stoat.chat/  "),
            "wss://ws.stoat.chat/?version=1&format=json"
        );
    }

    #[test]
    fn test_ulid_timestamp_ms_decoding() {
        assert_eq!(
            ulid_timestamp_ms("01ARZ3NDEKTSV4RRFFQ69G5FAV"),
            Some(1_469_922_850_259)
        );
        assert_eq!(
            ulid_timestamp_ms("01AN4Z07BY79KA1307SR9X4MV3"),
            Some(1_465_824_320_894)
        );
        assert_eq!(ulid_timestamp_ms("short"), None);
    }

    #[tokio::test]
    #[ignore]
    async fn test_live_stoat_ws_handshake() {
        let url = build_stoat_ws_url("wss://events.stoat.chat");
        let res = connect_async(&url).await;
        assert!(res.is_ok(), "Expected live WS handshake to succeed for {}, got: {:?}", url, res.err());
    }
}
