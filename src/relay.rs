use crate::discord::{run_discord_gateway, DiscordClient, DiscordGatewayUpdate, DiscordInboundMessage};
use crate::ffmpeg::{detect_ffmpeg, maybe_shrink_video_blocking};
use crate::models::{
    max_bytes_from_mb, ChannelLink, ConnectionStatus, DownloadedAttachment, FfmpegStatus, LogEntry,
    LogLevel, RelayCommand, RelayEvent,
};
use crate::stoat::{run_stoat_ws, StoatClient, StoatInboundMessage, StoatWsUpdate};
use crate::sync_state::{
    load_sync_state, save_sync_state, RelayedTarget, SyncPlatform, SyncState,
};
use chrono::Utc;
use std::collections::{HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use tokio::sync::{mpsc, watch, Mutex, RwLock};
use tokio::time::{sleep, Duration};

pub struct RelayHandle {
    pub cmd_tx: mpsc::UnboundedSender<RelayCommand>,
    pub event_rx: mpsc::UnboundedReceiver<RelayEvent>,
}

struct BoundedSeenIds {
    set: HashSet<String>,
    order: VecDeque<String>,
    cap: usize,
}

impl BoundedSeenIds {
    fn new(cap: usize) -> Self {
        Self {
            set: HashSet::new(),
            order: VecDeque::new(),
            cap,
        }
    }

    fn insert(&mut self, id: String) -> bool {
        if !self.set.insert(id.clone()) {
            return false;
        }
        self.order.push_back(id);
        while self.order.len() > self.cap {
            if let Some(old) = self.order.pop_front() {
                self.set.remove(&old);
            }
        }
        true
    }
}

#[derive(Clone)]
struct CatchupContext {
    links: Arc<RwLock<Vec<ChannelLink>>>,
    relay_active: Arc<AtomicBool>,
    discord_ready: Arc<AtomicBool>,
    stoat_ready: Arc<AtomicBool>,
    discord_bot_id: Arc<RwLock<String>>,
    stoat_bot_id: Arc<RwLock<String>>,
    discord_client: Arc<RwLock<Option<DiscordClient>>>,
    stoat_client: Arc<RwLock<Option<StoatClient>>>,
    ffmpeg_status: Arc<RwLock<FfmpegStatus>>,
    discord_max_mb: Arc<RwLock<f32>>,
    stoat_max_mb: Arc<RwLock<f32>>,
    sync_state: Arc<Mutex<SyncState>>,
    seen_discord_ids: Arc<Mutex<BoundedSeenIds>>,
    seen_stoat_ids: Arc<Mutex<BoundedSeenIds>>,
    catchup_lock: Arc<Mutex<()>>,
    event_tx: mpsc::UnboundedSender<RelayEvent>,
    egui_ctx: egui::Context,
}

pub fn spawn_relay_engine(
    initial_links: Vec<ChannelLink>,
    initial_always_on: bool,
    initial_ffmpeg_path: String,
    initial_discord_max_mb: f32,
    initial_stoat_max_mb: f32,
    egui_ctx: egui::Context,
) -> RelayHandle {
    let (cmd_tx, mut cmd_rx) = mpsc::unbounded_channel::<RelayCommand>();
    let (event_tx, event_rx) = mpsc::unbounded_channel::<RelayEvent>();

    std::thread::spawn(move || {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .expect("Failed creating Tokio runtime");

        rt.block_on(async move {
            let mut initial_sync = load_sync_state();
            let now_ms = Utc::now().timestamp_millis();
            if initial_sync.ensure_checkpoints_for_links(&initial_links, now_ms) {
                let _ = save_sync_state(&initial_sync);
            }

            let links = Arc::new(RwLock::new(initial_links));
            let relay_active = Arc::new(AtomicBool::new(initial_always_on));
            let ffmpeg_status = Arc::new(RwLock::new(detect_ffmpeg(&initial_ffmpeg_path)));
            let discord_max_mb = Arc::new(RwLock::new(initial_discord_max_mb));
            let stoat_max_mb = Arc::new(RwLock::new(initial_stoat_max_mb));

            let sync_state = Arc::new(Mutex::new(initial_sync));
            let pending_self_deletes: Arc<Mutex<HashSet<String>>> =
                Arc::new(Mutex::new(HashSet::new()));

            // Notify UI of initial ffmpeg check
            {
                let st = ffmpeg_status.read().await.clone();
                let _ = event_tx.send(RelayEvent::FfmpegStatus(st));
                egui_ctx.request_repaint();
            }

            let discord_client: Arc<RwLock<Option<DiscordClient>>> = Arc::new(RwLock::new(None));
            let stoat_client: Arc<RwLock<Option<StoatClient>>> = Arc::new(RwLock::new(None));
            let discord_ready = Arc::new(AtomicBool::new(false));
            let stoat_ready = Arc::new(AtomicBool::new(false));
            let discord_bot_id = Arc::new(RwLock::new(String::new()));
            let stoat_bot_id = Arc::new(RwLock::new(String::new()));

            let mut discord_stop_tx: Option<watch::Sender<bool>> = None;
            let mut stoat_stop_tx: Option<watch::Sender<bool>> = None;

            let (dc_upd_tx, mut dc_upd_rx) = mpsc::unbounded_channel::<DiscordGatewayUpdate>();
            let (st_upd_tx, mut st_upd_rx) = mpsc::unbounded_channel::<StoatWsUpdate>();

            let seen_discord_ids = Arc::new(Mutex::new(BoundedSeenIds::new(5000)));
            let seen_stoat_ids = Arc::new(Mutex::new(BoundedSeenIds::new(5000)));
            let catchup_lock = Arc::new(Mutex::new(()));

            let catchup_ctx = CatchupContext {
                links: links.clone(),
                relay_active: relay_active.clone(),
                discord_ready: discord_ready.clone(),
                stoat_ready: stoat_ready.clone(),
                discord_bot_id: discord_bot_id.clone(),
                stoat_bot_id: stoat_bot_id.clone(),
                discord_client: discord_client.clone(),
                stoat_client: stoat_client.clone(),
                ffmpeg_status: ffmpeg_status.clone(),
                discord_max_mb: discord_max_mb.clone(),
                stoat_max_mb: stoat_max_mb.clone(),
                sync_state: sync_state.clone(),
                seen_discord_ids: seen_discord_ids.clone(),
                seen_stoat_ids: seen_stoat_ids.clone(),
                catchup_lock: catchup_lock.clone(),
                event_tx: event_tx.clone(),
                egui_ctx: egui_ctx.clone(),
            };

            let send_event = |evt: RelayEvent| {
                let _ = event_tx.send(evt);
                egui_ctx.request_repaint();
            };

            loop {
                tokio::select! {
                    Some(cmd) = cmd_rx.recv() => {
                        match cmd {
                            RelayCommand::CheckFfmpeg(custom_path) => {
                                let status = tokio::task::spawn_blocking(move || detect_ffmpeg(&custom_path))
                                    .await
                                    .unwrap_or_default();
                                *ffmpeg_status.write().await = status.clone();
                                send_event(RelayEvent::FfmpegStatus(status));
                            }
                            RelayCommand::SetRelayActive(active) => {
                                relay_active.store(active, Ordering::SeqCst);
                                send_event(RelayEvent::Log(LogEntry::new(
                                    LogLevel::Info,
                                    "Relay",
                                    if active { "Always-On Relay enabled" } else { "Relay paused" },
                                )));
                                if active {
                                    trigger_catchup(&catchup_ctx);
                                }
                            }
                            RelayCommand::UpdateLinks(new_links) => {
                                {
                                    let mut guard = sync_state.lock().await;
                                    let now = Utc::now().timestamp_millis();
                                    if guard.ensure_checkpoints_for_links(&new_links, now) {
                                        let _ = save_sync_state(&guard);
                                    }
                                }
                                *links.write().await = new_links;
                                trigger_catchup(&catchup_ctx);
                            }
                            RelayCommand::UpdateSizeLimits {
                                discord_max_mb: dc_mb,
                                stoat_max_mb: st_mb,
                            } => {
                                *discord_max_mb.write().await = dc_mb;
                                *stoat_max_mb.write().await = st_mb;
                            }
                            RelayCommand::DisconnectDiscord => {
                                discord_ready.store(false, Ordering::SeqCst);
                                if let Some(tx) = discord_stop_tx.take() {
                                    let _ = tx.send(true);
                                }
                                *discord_client.write().await = None;
                                send_event(RelayEvent::DiscordStatus(ConnectionStatus::Disconnected));
                            }
                            RelayCommand::DisconnectStoat => {
                                stoat_ready.store(false, Ordering::SeqCst);
                                if let Some(tx) = stoat_stop_tx.take() {
                                    let _ = tx.send(true);
                                }
                                *stoat_client.write().await = None;
                                send_event(RelayEvent::StoatStatus(ConnectionStatus::Disconnected));
                            }
                            RelayCommand::ConnectDiscord { token } => {
                                discord_ready.store(false, Ordering::SeqCst);
                                if let Some(tx) = discord_stop_tx.take() {
                                    let _ = tx.send(true);
                                }
                                let trimmed = token.trim().to_string();
                                if trimmed.is_empty() {
                                    send_event(RelayEvent::DiscordStatus(ConnectionStatus::Error("Bot key is empty".into())));
                                    continue;
                                }

                                send_event(RelayEvent::DiscordStatus(ConnectionStatus::Connecting));
                                let client = DiscordClient::new(trimmed);
                                *discord_client.write().await = Some(client.clone());

                                let ev_tx = event_tx.clone();
                                let ctx_c = egui_ctx.clone();
                                let upd_tx = dc_upd_tx.clone();
                                let dc_id_lock = discord_bot_id.clone();
                                let (stop_tx, stop_rx) = watch::channel(false);
                                discord_stop_tx = Some(stop_tx);

                                tokio::spawn(async move {
                                    match client.get_me().await {
                                        Ok((bot_id, bot_name)) => {
                                            *dc_id_lock.write().await = bot_id.clone();
                                            let _ = ev_tx.send(RelayEvent::DiscordStatus(ConnectionStatus::Connected {
                                                bot_id,
                                                bot_name: bot_name.clone(),
                                            }));
                                            let _ = ev_tx.send(RelayEvent::Log(LogEntry::new(
                                                LogLevel::Success,
                                                "Discord",
                                                format!("Authenticated as @{}", bot_name),
                                            )));
                                            if let Ok(guilds) = client.get_guilds().await {
                                                let _ = ev_tx.send(RelayEvent::DiscordGuilds(guilds));
                                            }
                                            ctx_c.request_repaint();
                                            run_discord_gateway(client, stop_rx, upd_tx).await;
                                        }
                                        Err(err) => {
                                            let _ = ev_tx.send(RelayEvent::DiscordStatus(ConnectionStatus::Error(err.clone())));
                                            let _ = ev_tx.send(RelayEvent::Log(LogEntry::new(
                                                LogLevel::Error,
                                                "Discord",
                                                err,
                                            )));
                                            ctx_c.request_repaint();
                                        }
                                    }
                                });
                            }
                            RelayCommand::LoadDiscordChannels { token, guild_id } => {
                                let client_opt = discord_client.read().await.clone();
                                let client = client_opt.unwrap_or_else(|| DiscordClient::new(token));
                                let ev_tx = event_tx.clone();
                                let ctx_c = egui_ctx.clone();
                                tokio::spawn(async move {
                                    match client.get_guild_channels_and_threads(&guild_id).await {
                                        Ok(channels) => {
                                            let _ = ev_tx.send(RelayEvent::DiscordChannels { guild_id, channels });
                                        }
                                        Err(e) => {
                                            let _ = ev_tx.send(RelayEvent::Log(LogEntry::new(
                                                LogLevel::Error,
                                                "Discord",
                                                e,
                                            )));
                                        }
                                    }
                                    ctx_c.request_repaint();
                                });
                            }
                            RelayCommand::ConnectStoat { token, api_url } => {
                                stoat_ready.store(false, Ordering::SeqCst);
                                if let Some(tx) = stoat_stop_tx.take() {
                                    let _ = tx.send(true);
                                }
                                let trimmed = token.trim().to_string();
                                if trimmed.is_empty() {
                                    send_event(RelayEvent::StoatStatus(ConnectionStatus::Error("Bot key is empty".into())));
                                    continue;
                                }

                                send_event(RelayEvent::StoatStatus(ConnectionStatus::Connecting));
                                let client = StoatClient::new(trimmed, api_url);
                                *stoat_client.write().await = Some(client.clone());

                                let ev_tx = event_tx.clone();
                                let ctx_c = egui_ctx.clone();
                                let upd_tx = st_upd_tx.clone();
                                let st_id_lock = stoat_bot_id.clone();
                                let (stop_tx, stop_rx) = watch::channel(false);
                                stoat_stop_tx = Some(stop_tx);

                                tokio::spawn(async move {
                                    if let Err(e) = client.discover().await {
                                        let _ = ev_tx.send(RelayEvent::StoatStatus(ConnectionStatus::Error(e.clone())));
                                        let _ = ev_tx.send(RelayEvent::Log(LogEntry::new(LogLevel::Error, "Stoat", e)));
                                        ctx_c.request_repaint();
                                        return;
                                    }
                                    match client.get_me().await {
                                        Ok((bot_id, bot_name)) => {
                                            *st_id_lock.write().await = bot_id.clone();
                                            let _ = ev_tx.send(RelayEvent::Log(LogEntry::new(
                                                LogLevel::Success,
                                                "Stoat",
                                                format!("Authenticated as @{}", bot_name),
                                            )));
                                            ctx_c.request_repaint();
                                            run_stoat_ws(client, bot_id, bot_name, stop_rx, upd_tx).await;
                                        }
                                        Err(err) => {
                                            let _ = ev_tx.send(RelayEvent::StoatStatus(ConnectionStatus::Error(err.clone())));
                                            let _ = ev_tx.send(RelayEvent::Log(LogEntry::new(
                                                LogLevel::Error,
                                                "Stoat",
                                                err,
                                            )));
                                            ctx_c.request_repaint();
                                        }
                                    }
                                });
                            }
                        }
                    }
                    Some(upd) = dc_upd_rx.recv() => {
                        match upd {
                            DiscordGatewayUpdate::Connected { bot_id, bot_name } => {
                                *discord_bot_id.write().await = bot_id.clone();
                                discord_ready.store(true, Ordering::SeqCst);
                                send_event(RelayEvent::DiscordStatus(ConnectionStatus::Connected { bot_id, bot_name }));
                                trigger_catchup(&catchup_ctx);
                            }
                            DiscordGatewayUpdate::Disconnected(reason) => {
                                discord_ready.store(false, Ordering::SeqCst);
                                send_event(RelayEvent::DiscordStatus(ConnectionStatus::Error(reason.clone())));
                                send_event(RelayEvent::Log(LogEntry::new(LogLevel::Warning, "Discord", reason)));
                            }
                            DiscordGatewayUpdate::ThreadCreated { guild_id, channel } => {
                                send_event(RelayEvent::DiscordThreadAdded { guild_id, channel });
                            }
                            DiscordGatewayUpdate::Log(msg) => {
                                send_event(RelayEvent::Log(LogEntry::new(LogLevel::Info, "Discord", msg)));
                            }
                            DiscordGatewayUpdate::Message(msg) => {
                                if !relay_active.load(Ordering::SeqCst) {
                                    continue;
                                }
                                if !seen_discord_ids.lock().await.insert(msg.id.clone()) {
                                    continue;
                                }

                                let matching_links: Vec<ChannelLink> = {
                                    let guard = links.read().await;
                                    guard
                                        .iter()
                                        .filter(|l| l.enabled && l.discord_channel_id == msg.channel_id)
                                        .cloned()
                                        .collect()
                                };

                                if matching_links.is_empty() {
                                    continue;
                                }

                                let dc = discord_client.read().await.clone();
                                let st = stoat_client.read().await.clone();
                                let ff = ffmpeg_status.read().await.clone();
                                let target_max_bytes = max_bytes_from_mb(*stoat_max_mb.read().await);
                                let ev_tx = event_tx.clone();
                                let ctx_c = egui_ctx.clone();
                                let sync_c = sync_state.clone();

                                if let (Some(dc), Some(st)) = (dc, st) {
                                    tokio::spawn(async move {
                                        relay_discord_to_stoat(
                                            dc,
                                            st,
                                            ff,
                                            target_max_bytes,
                                            msg,
                                            matching_links,
                                            sync_c,
                                            ev_tx,
                                            ctx_c,
                                        )
                                        .await;
                                    });
                                }
                            }
                            DiscordGatewayUpdate::MessageEdited { id, channel_id, content } => {
                                if !relay_active.load(Ordering::SeqCst) {
                                    continue;
                                }
                                let targets = {
                                    let guard = sync_state.lock().await;
                                    guard.find_source_targets(SyncPlatform::Discord, &channel_id, &id)
                                };
                                if let Some(targets) = targets {
                                    if let Some(st) = stoat_client.read().await.clone() {
                                        let ev_tx = event_tx.clone();
                                        let ctx_c = egui_ctx.clone();
                                        tokio::spawn(async move {
                                            for t in targets {
                                                match st
                                                    .edit_relayed_message(
                                                        &t.dest_channel_id,
                                                        &t.dest_message_ids,
                                                        &t.author_name,
                                                        t.fallback_prefixed,
                                                        &content,
                                                    )
                                                    .await
                                                {
                                                    Ok(()) => {
                                                        let _ = ev_tx.send(RelayEvent::Log(LogEntry::new(
                                                            LogLevel::Info,
                                                            "Edit Sync",
                                                            format!("Discord -> Stoat updated message in #{}", t.dest_channel_id),
                                                        )));
                                                    }
                                                    Err(e) => {
                                                        let _ = ev_tx.send(RelayEvent::Log(LogEntry::new(
                                                            LogLevel::Warning,
                                                            "Edit Sync",
                                                            format!("Discord -> Stoat edit failed: {}", e),
                                                        )));
                                                    }
                                                }
                                            }
                                            ctx_c.request_repaint();
                                        });
                                    }
                                }
                            }
                            DiscordGatewayUpdate::MessagesDeleted { channel_id, message_ids } => {
                                if !relay_active.load(Ordering::SeqCst) {
                                    continue;
                                }
                                let dc = discord_client.read().await.clone();
                                let st = stoat_client.read().await.clone();
                                let ev_tx = event_tx.clone();
                                let ctx_c = egui_ctx.clone();
                                let sync_c = sync_state.clone();
                                let del_c = pending_self_deletes.clone();

                                tokio::spawn(async move {
                                    for msg_id in message_ids {
                                        if del_c.lock().await.remove(&msg_id) {
                                            continue;
                                        }
                                        let action = {
                                            let mut guard = sync_c.lock().await;
                                            let res = guard.take_delete_counterparts(
                                                SyncPlatform::Discord,
                                                &channel_id,
                                                &msg_id,
                                            );
                                            if res.is_some() {
                                                let _ = save_sync_state(&guard);
                                            }
                                            res
                                        };
                                        if let Some((dest_platform, targets)) = action {
                                            for t in targets {
                                                for dest_id in &t.dest_message_ids {
                                                    del_c.lock().await.insert(dest_id.clone());
                                                    let res = match dest_platform {
                                                        SyncPlatform::Stoat => {
                                                            if let Some(ref st_c) = st {
                                                                st_c.delete_message(&t.dest_channel_id, dest_id).await
                                                            } else {
                                                                Err("Stoat client not connected".into())
                                                            }
                                                        }
                                                        SyncPlatform::Discord => {
                                                            if let Some(ref dc_c) = dc {
                                                                dc_c.delete_relayed_message(
                                                                    &t.dest_channel_id,
                                                                    t.discord_parent_id.as_deref(),
                                                                    t.discord_is_thread,
                                                                    t.via_webhook,
                                                                    dest_id,
                                                                )
                                                                .await
                                                            } else {
                                                                Err("Discord client not connected".into())
                                                            }
                                                        }
                                                    };
                                                    match res {
                                                        Ok(()) => {
                                                            let _ = ev_tx.send(RelayEvent::Log(LogEntry::new(
                                                                LogLevel::Info,
                                                                "Delete Sync",
                                                                format!("Removed counterpart message {} on {:?}", dest_id, dest_platform),
                                                            )));
                                                        }
                                                        Err(e) => {
                                                            let _ = ev_tx.send(RelayEvent::Log(LogEntry::new(
                                                                LogLevel::Warning,
                                                                "Delete Sync",
                                                                format!("Delete sync failed for {}: {}", dest_id, e),
                                                            )));
                                                        }
                                                    }
                                                }
                                            }
                                        }
                                    }
                                    ctx_c.request_repaint();
                                });
                            }
                        }
                    }
                    Some(upd) = st_upd_rx.recv() => {
                        match upd {
                            StoatWsUpdate::Connected { bot_id, bot_name } => {
                                *stoat_bot_id.write().await = bot_id.clone();
                                stoat_ready.store(true, Ordering::SeqCst);
                                send_event(RelayEvent::StoatStatus(ConnectionStatus::Connected { bot_id, bot_name }));
                                trigger_catchup(&catchup_ctx);
                            }
                            StoatWsUpdate::Disconnected(reason) => {
                                stoat_ready.store(false, Ordering::SeqCst);
                                send_event(RelayEvent::StoatStatus(ConnectionStatus::Error(reason.clone())));
                                send_event(RelayEvent::Log(LogEntry::new(LogLevel::Warning, "Stoat", reason)));
                            }
                            StoatWsUpdate::ReadyData { servers, channels } => {
                                send_event(RelayEvent::StoatServersAndChannels { servers, channels });
                            }
                            StoatWsUpdate::Log(msg) => {
                                send_event(RelayEvent::Log(LogEntry::new(LogLevel::Info, "Stoat", msg)));
                            }
                            StoatWsUpdate::Message(msg) => {
                                if !relay_active.load(Ordering::SeqCst) {
                                    continue;
                                }
                                if !seen_stoat_ids.lock().await.insert(msg.id.clone()) {
                                    continue;
                                }

                                let matching_links: Vec<ChannelLink> = {
                                    let guard = links.read().await;
                                    guard
                                        .iter()
                                        .filter(|l| l.enabled && l.stoat_channel_id == msg.channel_id)
                                        .cloned()
                                        .collect()
                                };

                                if matching_links.is_empty() {
                                    continue;
                                }

                                let dc = discord_client.read().await.clone();
                                let st = stoat_client.read().await.clone();
                                let ff = ffmpeg_status.read().await.clone();
                                let target_max_bytes = max_bytes_from_mb(*discord_max_mb.read().await);
                                let ev_tx = event_tx.clone();
                                let ctx_c = egui_ctx.clone();
                                let sync_c = sync_state.clone();

                                if let (Some(dc), Some(st)) = (dc, st) {
                                    tokio::spawn(async move {
                                        relay_stoat_to_discord(
                                            dc,
                                            st,
                                            ff,
                                            target_max_bytes,
                                            msg,
                                            matching_links,
                                            sync_c,
                                            ev_tx,
                                            ctx_c,
                                        )
                                        .await;
                                    });
                                }
                            }
                            StoatWsUpdate::MessageEdited { id, channel_id, content } => {
                                if !relay_active.load(Ordering::SeqCst) {
                                    continue;
                                }
                                let targets = {
                                    let guard = sync_state.lock().await;
                                    guard.find_source_targets(SyncPlatform::Stoat, &channel_id, &id)
                                };
                                if let Some(targets) = targets {
                                    if let Some(dc) = discord_client.read().await.clone() {
                                        let ev_tx = event_tx.clone();
                                        let ctx_c = egui_ctx.clone();
                                        tokio::spawn(async move {
                                            for t in targets {
                                                match dc
                                                    .edit_relayed_message(
                                                        &t.dest_channel_id,
                                                        t.discord_parent_id.as_deref(),
                                                        t.discord_is_thread,
                                                        t.via_webhook,
                                                        t.fallback_prefixed,
                                                        &t.author_name,
                                                        &t.dest_message_ids,
                                                        &content,
                                                    )
                                                    .await
                                                {
                                                    Ok(()) => {
                                                        let _ = ev_tx.send(RelayEvent::Log(LogEntry::new(
                                                            LogLevel::Info,
                                                            "Edit Sync",
                                                            format!("Stoat -> Discord updated message in {}", t.dest_channel_id),
                                                        )));
                                                    }
                                                    Err(e) => {
                                                        let _ = ev_tx.send(RelayEvent::Log(LogEntry::new(
                                                            LogLevel::Warning,
                                                            "Edit Sync",
                                                            format!("Stoat -> Discord edit failed: {}", e),
                                                        )));
                                                    }
                                                }
                                            }
                                            ctx_c.request_repaint();
                                        });
                                    }
                                }
                            }
                            StoatWsUpdate::MessagesDeleted { channel_id, message_ids } => {
                                if !relay_active.load(Ordering::SeqCst) {
                                    continue;
                                }
                                let dc = discord_client.read().await.clone();
                                let st = stoat_client.read().await.clone();
                                let ev_tx = event_tx.clone();
                                let ctx_c = egui_ctx.clone();
                                let sync_c = sync_state.clone();
                                let del_c = pending_self_deletes.clone();

                                tokio::spawn(async move {
                                    for msg_id in message_ids {
                                        if del_c.lock().await.remove(&msg_id) {
                                            continue;
                                        }
                                        let action = {
                                            let mut guard = sync_c.lock().await;
                                            let res = guard.take_delete_counterparts(
                                                SyncPlatform::Stoat,
                                                &channel_id,
                                                &msg_id,
                                            );
                                            if res.is_some() {
                                                let _ = save_sync_state(&guard);
                                            }
                                            res
                                        };
                                        if let Some((dest_platform, targets)) = action {
                                            for t in targets {
                                                for dest_id in &t.dest_message_ids {
                                                    del_c.lock().await.insert(dest_id.clone());
                                                    let res = match dest_platform {
                                                        SyncPlatform::Discord => {
                                                            if let Some(ref dc_c) = dc {
                                                                dc_c.delete_relayed_message(
                                                                    &t.dest_channel_id,
                                                                    t.discord_parent_id.as_deref(),
                                                                    t.discord_is_thread,
                                                                    t.via_webhook,
                                                                    dest_id,
                                                                )
                                                                .await
                                                            } else {
                                                                Err("Discord client not connected".into())
                                                            }
                                                        }
                                                        SyncPlatform::Stoat => {
                                                            if let Some(ref st_c) = st {
                                                                st_c.delete_message(&t.dest_channel_id, dest_id).await
                                                            } else {
                                                                Err("Stoat client not connected".into())
                                                            }
                                                        }
                                                    };
                                                    match res {
                                                        Ok(()) => {
                                                            let _ = ev_tx.send(RelayEvent::Log(LogEntry::new(
                                                                LogLevel::Info,
                                                                "Delete Sync",
                                                                format!("Removed counterpart message {} on {:?}", dest_id, dest_platform),
                                                            )));
                                                        }
                                                        Err(e) => {
                                                            let _ = ev_tx.send(RelayEvent::Log(LogEntry::new(
                                                                LogLevel::Warning,
                                                                "Delete Sync",
                                                                format!("Delete sync failed for {}: {}", dest_id, e),
                                                            )));
                                                        }
                                                    }
                                                }
                                            }
                                        }
                                    }
                                    ctx_c.request_repaint();
                                });
                            }
                        }
                    }
                }
            }
        });
    });

    RelayHandle { cmd_tx, event_rx }
}

fn trigger_catchup(ctx: &CatchupContext) {
    if !ctx.relay_active.load(Ordering::SeqCst)
        || !ctx.discord_ready.load(Ordering::SeqCst)
        || !ctx.stoat_ready.load(Ordering::SeqCst)
    {
        return;
    }
    let ctx_c = ctx.clone();
    tokio::spawn(async move {
        run_catchup_pass(ctx_c).await;
    });
}

async fn run_catchup_pass(ctx: CatchupContext) {
    let _guard = ctx.catchup_lock.lock().await;

    if !ctx.relay_active.load(Ordering::SeqCst)
        || !ctx.discord_ready.load(Ordering::SeqCst)
        || !ctx.stoat_ready.load(Ordering::SeqCst)
    {
        return;
    }

    let (Some(dc), Some(st)) = (
        ctx.discord_client.read().await.clone(),
        ctx.stoat_client.read().await.clone(),
    ) else {
        return;
    };

    let enabled_links: Vec<ChannelLink> = {
        let guard = ctx.links.read().await;
        guard.iter().filter(|l| l.enabled).cloned().collect()
    };

    if enabled_links.is_empty() {
        return;
    }

    let ff = ctx.ffmpeg_status.read().await.clone();
    let dc_max_bytes = max_bytes_from_mb(*ctx.discord_max_mb.read().await);
    let st_max_bytes = max_bytes_from_mb(*ctx.stoat_max_mb.read().await);
    let dc_bot_id = ctx.discord_bot_id.read().await.clone();
    let st_bot_id = ctx.stoat_bot_id.read().await.clone();

    let mut total_dc_to_st = 0usize;
    let mut total_st_to_dc = 0usize;

    for link in &enabled_links {
        if !ctx.relay_active.load(Ordering::SeqCst) {
            break;
        }

        // 1) Catch up Discord -> Stoat
        let dc_after_ms = {
            let guard = ctx.sync_state.lock().await;
            guard
                .get_checkpoint_ms(&link.id, SyncPlatform::Discord)
                .unwrap_or_else(|| Utc::now().timestamp_millis())
        };

        match dc
            .fetch_messages_since(
                &link.discord_channel_id,
                dc_after_ms,
                &dc_bot_id,
                link.discord_parent_id.as_deref(),
                link.discord_is_thread,
            )
            .await
        {
            Ok(missed_dc) => {
                for msg in missed_dc {
                    if !ctx.relay_active.load(Ordering::SeqCst) {
                        break;
                    }
                    let already_synced = {
                        let guard = ctx.sync_state.lock().await;
                        guard.has_source_record(SyncPlatform::Discord, &msg.channel_id, &msg.id)
                    };
                    if already_synced || !ctx.seen_discord_ids.lock().await.insert(msg.id.clone()) {
                        let mut guard = ctx.sync_state.lock().await;
                        if guard.advance_checkpoint(&link.id, SyncPlatform::Discord, msg.timestamp_ms) {
                            let _ = save_sync_state(&guard);
                        }
                        continue;
                    }

                    relay_discord_to_stoat(
                        dc.clone(),
                        st.clone(),
                        ff.clone(),
                        st_max_bytes,
                        msg,
                        vec![link.clone()],
                        ctx.sync_state.clone(),
                        ctx.event_tx.clone(),
                        ctx.egui_ctx.clone(),
                    )
                    .await;
                    total_dc_to_st += 1;
                    sleep(Duration::from_millis(400)).await;
                }
            }
            Err(e) => {
                let _ = ctx.event_tx.send(RelayEvent::Log(LogEntry::new(
                    LogLevel::Warning,
                    "Catch-Up",
                    format!("Discord history check failed for {}: {}", link.discord_channel_name, e),
                )));
            }
        }

        // Gentle spacing between services
        sleep(Duration::from_millis(250)).await;

        // 2) Catch up Stoat -> Discord
        let st_after_ms = {
            let guard = ctx.sync_state.lock().await;
            guard
                .get_checkpoint_ms(&link.id, SyncPlatform::Stoat)
                .unwrap_or_else(|| Utc::now().timestamp_millis())
        };

        match st
            .fetch_messages_since(&link.stoat_channel_id, st_after_ms, &st_bot_id)
            .await
        {
            Ok(missed_st) => {
                for msg in missed_st {
                    if !ctx.relay_active.load(Ordering::SeqCst) {
                        break;
                    }
                    let already_synced = {
                        let guard = ctx.sync_state.lock().await;
                        guard.has_source_record(SyncPlatform::Stoat, &msg.channel_id, &msg.id)
                    };
                    if already_synced || !ctx.seen_stoat_ids.lock().await.insert(msg.id.clone()) {
                        let mut guard = ctx.sync_state.lock().await;
                        if guard.advance_checkpoint(&link.id, SyncPlatform::Stoat, msg.timestamp_ms) {
                            let _ = save_sync_state(&guard);
                        }
                        continue;
                    }

                    relay_stoat_to_discord(
                        dc.clone(),
                        st.clone(),
                        ff.clone(),
                        dc_max_bytes,
                        msg,
                        vec![link.clone()],
                        ctx.sync_state.clone(),
                        ctx.event_tx.clone(),
                        ctx.egui_ctx.clone(),
                    )
                    .await;
                    total_st_to_dc += 1;
                    sleep(Duration::from_millis(400)).await;
                }
            }
            Err(e) => {
                let _ = ctx.event_tx.send(RelayEvent::Log(LogEntry::new(
                    LogLevel::Warning,
                    "Catch-Up",
                    format!("Stoat history check failed for #{}: {}", link.stoat_channel_name, e),
                )));
            }
        }
    }

    if total_dc_to_st > 0 || total_st_to_dc > 0 {
        let _ = ctx.event_tx.send(RelayEvent::Log(LogEntry::new(
            LogLevel::Success,
            "Catch-Up",
            format!(
                "Caught up missed posts in order: {} Discord -> Stoat, {} Stoat -> Discord",
                total_dc_to_st, total_st_to_dc
            ),
        )));
    } else {
        let _ = ctx.event_tx.send(RelayEvent::Log(LogEntry::new(
            LogLevel::Info,
            "Catch-Up",
            "Startup/reconnect check complete: all linked channels are up to date",
        )));
    }
    ctx.egui_ctx.request_repaint();
}

async fn relay_discord_to_stoat(
    dc: DiscordClient,
    st: StoatClient,
    ffmpeg: FfmpegStatus,
    max_bytes: usize,
    msg: DiscordInboundMessage,
    links: Vec<ChannelLink>,
    sync_state: Arc<Mutex<SyncState>>,
    ev_tx: mpsc::UnboundedSender<RelayEvent>,
    ctx: egui::Context,
) {
    let mut prepared_attachments: Vec<DownloadedAttachment> = Vec::new();
    let mut skipped_notes: Vec<String> = Vec::new();

    for att in &msg.attachments {
        match dc.download_url(&att.url).await {
            Ok(bytes) => {
                let ff_clone = ffmpeg.clone();
                let fname = att.filename.clone();
                let ctype = att.content_type.clone();
                let res = tokio::task::spawn_blocking(move || {
                    maybe_shrink_video_blocking(&ff_clone, bytes, &fname, ctype.as_deref(), max_bytes)
                })
                .await;

                match res {
                    Ok(Ok((final_bytes, final_name, note))) => {
                        if let Some(n) = note {
                            let _ = ev_tx.send(RelayEvent::Log(LogEntry::new(
                                LogLevel::Info,
                                "FFmpeg",
                                n,
                            )));
                        }
                        let new_ct = if final_name.ends_with(".mp4")
                            && att.content_type.as_deref() != Some("video/mp4")
                        {
                            Some("video/mp4".to_string())
                        } else {
                            att.content_type.clone()
                        };
                        prepared_attachments.push(DownloadedAttachment {
                            filename: final_name,
                            bytes: final_bytes,
                            content_type: new_ct,
                        });
                    }
                    Ok(Err(err)) => {
                        skipped_notes.push(format!("[Skipped attachment: {}]", err));
                        let _ = ev_tx.send(RelayEvent::Log(LogEntry::new(
                            LogLevel::Warning,
                            "Discord -> Stoat",
                            err,
                        )));
                    }
                    Err(e) => {
                        let _ = ev_tx.send(RelayEvent::Log(LogEntry::new(
                            LogLevel::Error,
                            "FFmpeg",
                            format!("Compression task error: {}", e),
                        )));
                    }
                }
            }
            Err(e) => {
                let _ = ev_tx.send(RelayEvent::Log(LogEntry::new(
                    LogLevel::Error,
                    "Discord -> Stoat",
                    e,
                )));
            }
        }
    }

    let mut final_content = msg.content.clone();
    if !skipped_notes.is_empty() {
        if !final_content.is_empty() {
            final_content.push('\n');
        }
        final_content.push_str(&skipped_notes.join("\n"));
    }

    for link in links {
        let atts_for_link = prepared_attachments.clone();
        match st
            .send_relayed_message(
                &link.stoat_channel_id,
                &msg.author_name,
                msg.author_avatar_url.as_deref(),
                &final_content,
                atts_for_link,
            )
            .await
        {
            Ok(sent_info) => {
                if let Some(w) = sent_info.warning_note {
                    let _ = ev_tx.send(RelayEvent::Log(LogEntry::new(
                        LogLevel::Warning,
                        "Stoat",
                        w,
                    )));
                }
                {
                    let mut guard = sync_state.lock().await;
                    guard.advance_checkpoint(&link.id, SyncPlatform::Discord, msg.timestamp_ms);
                    guard.record_relayed(
                        SyncPlatform::Discord,
                        msg.channel_id.clone(),
                        msg.id.clone(),
                        RelayedTarget {
                            link_id: link.id.clone(),
                            dest_channel_id: link.stoat_channel_id.clone(),
                            dest_message_ids: sent_info.message_ids,
                            via_webhook: false,
                            discord_parent_id: None,
                            discord_is_thread: false,
                            author_name: msg.author_name.clone(),
                            fallback_prefixed: sent_info.fallback_prefixed,
                        },
                    );
                    let _ = save_sync_state(&guard);
                }

                let _ = ev_tx.send(RelayEvent::IncrementLinkCounter(link.id.clone()));
                let _ = ev_tx.send(RelayEvent::Log(LogEntry::new(
                    LogLevel::Success,
                    "Discord -> Stoat",
                    format!(
                        "{} ({}) -> {} ({} file(s))",
                        link.discord_channel_name,
                        msg.author_name,
                        link.stoat_channel_name,
                        prepared_attachments.len()
                    ),
                )));
            }
            Err(e) => {
                let _ = ev_tx.send(RelayEvent::Log(LogEntry::new(
                    LogLevel::Error,
                    "Discord -> Stoat",
                    format!("{} -> {}: {}", link.discord_channel_name, link.stoat_channel_name, e),
                )));
            }
        }
    }

    ctx.request_repaint();
}

async fn relay_stoat_to_discord(
    dc: DiscordClient,
    st: StoatClient,
    ffmpeg: FfmpegStatus,
    max_bytes: usize,
    msg: StoatInboundMessage,
    links: Vec<ChannelLink>,
    sync_state: Arc<Mutex<SyncState>>,
    ev_tx: mpsc::UnboundedSender<RelayEvent>,
    ctx: egui::Context,
) {
    let mut prepared_attachments: Vec<DownloadedAttachment> = Vec::new();
    let mut skipped_notes: Vec<String> = Vec::new();

    for att in &msg.attachments {
        match st.download_url(&att.url).await {
            Ok(bytes) => {
                let ff_clone = ffmpeg.clone();
                let fname = att.filename.clone();
                let ctype = att.content_type.clone();
                let res = tokio::task::spawn_blocking(move || {
                    maybe_shrink_video_blocking(&ff_clone, bytes, &fname, ctype.as_deref(), max_bytes)
                })
                .await;

                match res {
                    Ok(Ok((final_bytes, final_name, note))) => {
                        if let Some(n) = note {
                            let _ = ev_tx.send(RelayEvent::Log(LogEntry::new(
                                LogLevel::Info,
                                "FFmpeg",
                                n,
                            )));
                        }
                        let new_ct = if final_name.ends_with(".mp4")
                            && att.content_type.as_deref() != Some("video/mp4")
                        {
                            Some("video/mp4".to_string())
                        } else {
                            att.content_type.clone()
                        };
                        prepared_attachments.push(DownloadedAttachment {
                            filename: final_name,
                            bytes: final_bytes,
                            content_type: new_ct,
                        });
                    }
                    Ok(Err(err)) => {
                        skipped_notes.push(format!("[Skipped attachment: {}]", err));
                        let _ = ev_tx.send(RelayEvent::Log(LogEntry::new(
                            LogLevel::Warning,
                            "Stoat -> Discord",
                            err,
                        )));
                    }
                    Err(e) => {
                        let _ = ev_tx.send(RelayEvent::Log(LogEntry::new(
                            LogLevel::Error,
                            "FFmpeg",
                            format!("Compression task error: {}", e),
                        )));
                    }
                }
            }
            Err(e) => {
                let _ = ev_tx.send(RelayEvent::Log(LogEntry::new(
                    LogLevel::Error,
                    "Stoat -> Discord",
                    e,
                )));
            }
        }
    }

    let mut final_content = msg.content.clone();
    if !skipped_notes.is_empty() {
        if !final_content.is_empty() {
            final_content.push('\n');
        }
        final_content.push_str(&skipped_notes.join("\n"));
    }

    for link in links {
        let atts_for_link = prepared_attachments.clone();
        match dc
            .send_relayed_message(
                &link.discord_channel_id,
                link.discord_parent_id.as_deref(),
                link.discord_is_thread,
                &msg.author_name,
                msg.author_avatar_url.as_deref(),
                &final_content,
                atts_for_link,
            )
            .await
        {
            Ok(sent_info) => {
                {
                    let mut guard = sync_state.lock().await;
                    guard.advance_checkpoint(&link.id, SyncPlatform::Stoat, msg.timestamp_ms);
                    guard.record_relayed(
                        SyncPlatform::Stoat,
                        msg.channel_id.clone(),
                        msg.id.clone(),
                        RelayedTarget {
                            link_id: link.id.clone(),
                            dest_channel_id: link.discord_channel_id.clone(),
                            dest_message_ids: sent_info.message_ids,
                            via_webhook: sent_info.via_webhook,
                            discord_parent_id: link.discord_parent_id.clone(),
                            discord_is_thread: link.discord_is_thread,
                            author_name: msg.author_name.clone(),
                            fallback_prefixed: sent_info.fallback_prefixed,
                        },
                    );
                    let _ = save_sync_state(&guard);
                }

                let _ = ev_tx.send(RelayEvent::IncrementLinkCounter(link.id.clone()));
                let _ = ev_tx.send(RelayEvent::Log(LogEntry::new(
                    LogLevel::Success,
                    "Stoat -> Discord",
                    format!(
                        "#{} ({}) -> {} ({} file(s))",
                        link.stoat_channel_name,
                        msg.author_name,
                        link.discord_channel_name,
                        prepared_attachments.len()
                    ),
                )));
            }
            Err(e) => {
                let _ = ev_tx.send(RelayEvent::Log(LogEntry::new(
                    LogLevel::Error,
                    "Stoat -> Discord",
                    format!("#{} -> {}: {}", link.stoat_channel_name, link.discord_channel_name, e),
                )));
            }
        }
    }

    ctx.request_repaint();
}
