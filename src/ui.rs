use crate::config::save_config;
use crate::models::{
    AppConfig, ChannelLink, ConnectionStatus, DiscordChannelItem, DiscordGuild, FfmpegStatus,
    LogEntry, LogLevel, RelayCommand, RelayEvent, StoatChannelItem, StoatServer,
};
use crate::relay::{spawn_relay_engine, RelayHandle};
use eframe::egui;
use egui::{Color32, CornerRadius, Margin, RichText, Stroke, Vec2};
use std::path::PathBuf;

const DISCORD_ACCENT: Color32 = Color32::from_rgb(88, 101, 242);
const STOAT_ACCENT: Color32 = Color32::from_rgb(255, 70, 84);
const BG_PANEL: Color32 = Color32::from_rgb(24, 27, 34);
const BG_CARD: Color32 = Color32::from_rgb(31, 35, 44);
const BG_ROW: Color32 = Color32::from_rgb(38, 43, 54);
const BORDER_SUBTLE: Color32 = Color32::from_rgb(56, 62, 77);
const TEXT_MUTED: Color32 = Color32::from_rgb(154, 162, 178);
const GREEN_OK: Color32 = Color32::from_rgb(67, 181, 129);
const AMBER_WARN: Color32 = Color32::from_rgb(250, 166, 26);
const RED_ERR: Color32 = Color32::from_rgb(240, 71, 71);
const MAX_ACTIVITY_LOGS: usize = 200;

pub struct RelayApp {
    config: AppConfig,
    relay: RelayHandle,

    discord_status: ConnectionStatus,
    stoat_status: ConnectionStatus,
    ffmpeg_status: FfmpegStatus,

    discord_guilds: Vec<DiscordGuild>,
    discord_channels: Vec<DiscordChannelItem>,
    selected_discord_guild_id: Option<String>,
    selected_discord_channel_id: Option<String>,
    discord_channel_filter: String,
    show_discord_key: bool,

    stoat_servers: Vec<StoatServer>,
    stoat_channels: Vec<StoatChannelItem>,
    selected_stoat_server_id: Option<String>,
    selected_stoat_channel_id: Option<String>,
    stoat_channel_filter: String,
    show_stoat_key: bool,

    logs: Vec<LogEntry>,
    show_logs: bool,
    show_settings: bool,
    status_banner: Option<(String, Color32)>,

    // Screenshot automation mode
    screenshot_path: Option<PathBuf>,
    screenshot_frames: u32,
    screenshot_requested: bool,
    screenshot_saved: bool,
}

impl RelayApp {
    pub fn new(cc: &eframe::CreationContext<'_>, config: AppConfig, screenshot_path: Option<PathBuf>) -> Self {
        apply_theme(&cc.egui_ctx);

        let relay = spawn_relay_engine(
            config.links.clone(),
            config.always_on,
            config.ffmpeg_path.clone(),
            config.discord_max_mb,
            config.stoat_max_mb,
            cc.egui_ctx.clone(),
        );

        let mut logs = Vec::new();
        logs.push(LogEntry::new(
            LogLevel::Info,
            "System",
            "Ready. Enter Discord and Stoat bot keys, select servers & channels, and click Add Link.",
        ));

        // Auto-connect on launch if keys are already saved and not in screenshot mode
        if screenshot_path.is_none() {
            if !config.discord_bot_key.trim().is_empty() {
                let _ = relay.cmd_tx.send(RelayCommand::ConnectDiscord {
                    token: config.discord_bot_key.clone(),
                });
            }
            if !config.stoat_bot_key.trim().is_empty() {
                let _ = relay.cmd_tx.send(RelayCommand::ConnectStoat {
                    token: config.stoat_bot_key.clone(),
                    api_url: config.stoat_api_url.clone(),
                });
            }
        }

        let selected_discord_guild_id = config.last_discord_guild_id.clone();
        let selected_discord_channel_id = config.last_discord_channel_id.clone();
        let selected_stoat_server_id = config.last_stoat_server_id.clone();
        let selected_stoat_channel_id = config.last_stoat_channel_id.clone();

        Self {
            config,
            relay,
            discord_status: ConnectionStatus::Disconnected,
            stoat_status: ConnectionStatus::Disconnected,
            ffmpeg_status: FfmpegStatus::default(),
            discord_guilds: Vec::new(),
            discord_channels: Vec::new(),
            selected_discord_guild_id,
            selected_discord_channel_id,
            discord_channel_filter: String::new(),
            show_discord_key: false,
            stoat_servers: Vec::new(),
            stoat_channels: Vec::new(),
            selected_stoat_server_id,
            selected_stoat_channel_id,
            stoat_channel_filter: String::new(),
            show_stoat_key: false,
            logs,
            show_logs: true,
            show_settings: false,
            status_banner: None,
            screenshot_path,
            screenshot_frames: 0,
            screenshot_requested: false,
            screenshot_saved: false,
        }
    }

    fn persist_config(&mut self) {
        self.config.last_discord_guild_id = self.selected_discord_guild_id.clone();
        self.config.last_discord_channel_id = self.selected_discord_channel_id.clone();
        self.config.last_stoat_server_id = self.selected_stoat_server_id.clone();
        self.config.last_stoat_channel_id = self.selected_stoat_channel_id.clone();
        if let Err(e) = save_config(&self.config) {
            self.push_log(LogEntry::new(LogLevel::Error, "Config", e));
        }
    }

    fn push_log(&mut self, entry: LogEntry) {
        append_bounded_log(&mut self.logs, entry);
    }

    fn poll_events(&mut self) {
        while let Ok(evt) = self.relay.event_rx.try_recv() {
            match evt {
                RelayEvent::DiscordStatus(st) => {
                    self.discord_status = st;
                }
                RelayEvent::DiscordGuilds(guilds) => {
                    self.discord_guilds = guilds;
                    // Auto-select saved or first guild and load its channels
                    if let Some(sel) = &self.selected_discord_guild_id {
                        if !self.discord_guilds.iter().any(|g| &g.id == sel) {
                            self.selected_discord_guild_id =
                                self.discord_guilds.first().map(|g| g.id.clone());
                        }
                    } else {
                        self.selected_discord_guild_id =
                            self.discord_guilds.first().map(|g| g.id.clone());
                    }

                    if let Some(gid) = self.selected_discord_guild_id.clone() {
                        let _ = self.relay.cmd_tx.send(RelayCommand::LoadDiscordChannels {
                            token: self.config.discord_bot_key.clone(),
                            guild_id: gid,
                        });
                    }
                }
                RelayEvent::DiscordChannels { guild_id, channels } => {
                    if self.selected_discord_guild_id.as_deref() == Some(&guild_id) {
                        self.discord_channels = channels;
                        if let Some(sel) = &self.selected_discord_channel_id {
                            if !self.discord_channels.iter().any(|c| &c.id == sel) {
                                self.selected_discord_channel_id =
                                    self.discord_channels.first().map(|c| c.id.clone());
                            }
                        } else {
                            self.selected_discord_channel_id =
                                self.discord_channels.first().map(|c| c.id.clone());
                        }
                    }
                }
                RelayEvent::DiscordThreadAdded { guild_id, channel } => {
                    if self.selected_discord_guild_id.as_deref() == Some(&guild_id)
                        && !self.discord_channels.iter().any(|c| c.id == channel.id)
                    {
                        self.discord_channels.push(channel);
                    }
                }
                RelayEvent::StoatStatus(st) => {
                    self.stoat_status = st;
                }
                RelayEvent::StoatServersAndChannels { servers, channels } => {
                    self.stoat_servers = servers;
                    self.stoat_channels = channels;
                    if let Some(sel) = &self.selected_stoat_server_id {
                        if !self.stoat_servers.iter().any(|s| &s.id == sel) {
                            self.selected_stoat_server_id =
                                self.stoat_servers.first().map(|s| s.id.clone());
                        }
                    } else {
                        self.selected_stoat_server_id =
                            self.stoat_servers.first().map(|s| s.id.clone());
                    }

                    let srv_id = self.selected_stoat_server_id.clone();
                    let valid_ch = self
                        .selected_stoat_channel_id
                        .as_ref()
                        .map(|cid| {
                            self.stoat_channels
                                .iter()
                                .any(|c| &c.id == cid && c.server_id == srv_id)
                        })
                        .unwrap_or(false);
                    if !valid_ch {
                        self.selected_stoat_channel_id = self
                            .stoat_channels
                            .iter()
                            .find(|c| c.server_id == srv_id)
                            .map(|c| c.id.clone());
                    }
                }
                RelayEvent::FfmpegStatus(st) => {
                    self.ffmpeg_status = st;
                }
                RelayEvent::Log(entry) => {
                    self.push_log(entry);
                }
                RelayEvent::IncrementLinkCounter(link_id) => {
                    if let Some(link) = self.config.links.iter_mut().find(|l| l.id == link_id) {
                        link.relayed_count = link.relayed_count.saturating_add(1);
                    }
                }
            }
        }
    }

    fn handle_screenshot_lifecycle(&mut self, ctx: &egui::Context) {
        let Some(path) = self.screenshot_path.clone() else {
            return;
        };

        ctx.request_repaint();
        self.screenshot_frames += 1;

        if self.screenshot_frames >= 115 && !self.screenshot_requested {
            self.screenshot_requested = true;
            ctx.send_viewport_cmd(egui::ViewportCommand::Screenshot(egui::UserData::default()));
        }

        let captured = ctx.input(|i| {
            i.events.iter().find_map(|ev| {
                if let egui::Event::Screenshot { image, .. } = ev {
                    Some(image.clone())
                } else {
                    None
                }
            })
        });

        if let Some(color_img) = captured {
            if !self.screenshot_saved {
                self.screenshot_saved = true;
                if let Some(parent) = path.parent() {
                    if !parent.as_os_str().is_empty() {
                        let _ = std::fs::create_dir_all(parent);
                    }
                }
                let [w, h] = color_img.size;
                let mut raw = Vec::with_capacity(w * h * 4);
                for px in &color_img.pixels {
                    raw.extend_from_slice(&px.to_array());
                }
                if let Some(rgba) = image::RgbaImage::from_raw(w as u32, h as u32, raw) {
                    if let Err(e) = rgba.save(&path) {
                        eprintln!("Failed saving screenshot to {}: {}", path.display(), e);
                    }
                }
                ctx.send_viewport_cmd(egui::ViewportCommand::Close);
            }
        } else if self.screenshot_frames >= 300 {
            ctx.send_viewport_cmd(egui::ViewportCommand::Close);
        }
    }

    fn selected_discord_guild(&self) -> Option<&DiscordGuild> {
        let id = self.selected_discord_guild_id.as_deref()?;
        self.discord_guilds.iter().find(|g| g.id == id)
    }

    fn selected_discord_channel(&self) -> Option<&DiscordChannelItem> {
        let id = self.selected_discord_channel_id.as_deref()?;
        self.discord_channels.iter().find(|c| c.id == id)
    }

    fn selected_stoat_server(&self) -> Option<&StoatServer> {
        let id = self.selected_stoat_server_id.as_deref()?;
        self.stoat_servers.iter().find(|s| s.id == id)
    }

    fn selected_stoat_channel(&self) -> Option<&StoatChannelItem> {
        let id = self.selected_stoat_channel_id.as_deref()?;
        self.stoat_channels.iter().find(|c| c.id == id)
    }

    fn try_add_link(&mut self) {
        let Some(dg) = self.selected_discord_guild().cloned() else {
            self.status_banner = Some(("Select a Discord Server first.".into(), AMBER_WARN));
            return;
        };
        let Some(dc) = self.selected_discord_channel().cloned() else {
            self.status_banner = Some(("Select a Discord Channel or Forum Thread first.".into(), AMBER_WARN));
            return;
        };
        let Some(ss) = self.selected_stoat_server().cloned() else {
            self.status_banner = Some(("Select a Stoat Server first.".into(), AMBER_WARN));
            return;
        };
        let Some(sc) = self.selected_stoat_channel().cloned() else {
            self.status_banner = Some(("Select a Stoat Channel first.".into(), AMBER_WARN));
            return;
        };

        let duplicate = self.config.links.iter().any(|l| {
            l.discord_channel_id == dc.id && l.stoat_channel_id == sc.id
        });
        if duplicate {
            self.status_banner = Some((
                "That Discord channel and Stoat channel are already linked.".into(),
                AMBER_WARN,
            ));
            return;
        }

        let new_link = ChannelLink::new(&dg, &dc, &ss, &sc);
        let summary = format!(
            "Added link: {} ({}) <-> {} (#{})",
            dg.name, dc.display_label(), ss.name, sc.name
        );
        self.config.links.push(new_link);
        let _ = self
            .relay
            .cmd_tx
            .send(RelayCommand::UpdateLinks(self.config.links.clone()));
        self.persist_config();
        self.status_banner = Some((summary.clone(), GREEN_OK));
        self.push_log(LogEntry::new(LogLevel::Success, "Links", summary));
    }

    fn render_top_bar(&mut self, ctx: &egui::Context) {
        egui::TopBottomPanel::top("top_bar")
            .frame(
                egui::Frame::new()
                    .fill(BG_CARD)
                    .inner_margin(Margin::symmetric(16, 10))
                    .stroke(Stroke::new(1.0_f32, BORDER_SUBTLE)),
            )
            .show(ctx, |ui| {
                ui.horizontal(|ui| {
                    ui.label(
                        RichText::new("Discord")
                            .size(18.0)
                            .strong()
                            .color(DISCORD_ACCENT),
                    );
                    ui.label(RichText::new("↔").size(18.0).strong().color(Color32::WHITE));
                    ui.label(
                        RichText::new("Stoat Relay")
                            .size(18.0)
                            .strong()
                            .color(STOAT_ACCENT),
                    );

                    ui.add_space(14.0);
                    status_pill(ui, "Discord", &self.discord_status);
                    status_pill(ui, "Stoat", &self.stoat_status);

                    let (ff_label, ff_color) = if self.ffmpeg_status.available {
                        (
                            format!(
                                "FFmpeg: Ready (DC {:.0}MB / ST {:.0}MB)",
                                self.config.discord_max_mb, self.config.stoat_max_mb
                            ),
                            GREEN_OK,
                        )
                    } else {
                        ("FFmpeg: Missing".to_string(), AMBER_WARN)
                    };
                    pill_badge(ui, &ff_label, ff_color);

                    ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                        if ui
                            .button(RichText::new("⚙ Settings").size(13.0))
                            .clicked()
                        {
                            self.show_settings = !self.show_settings;
                        }

                        ui.add_space(6.0);
                        let mut active = self.config.always_on;
                        let toggle_text = if active {
                            RichText::new("● Always-On Relay: ON").color(GREEN_OK).strong()
                        } else {
                            RichText::new("○ Always-On Relay: OFF").color(TEXT_MUTED)
                        };
                        if ui.checkbox(&mut active, toggle_text).changed() {
                            self.config.always_on = active;
                            let _ = self
                                .relay
                                .cmd_tx
                                .send(RelayCommand::SetRelayActive(active));
                            self.persist_config();
                        }
                    });
                });
            });
    }

    fn render_bottom_logs(&mut self, ctx: &egui::Context) {
        egui::TopBottomPanel::bottom("activity_log_panel")
            .resizable(self.show_logs)
            .min_height(if self.show_logs { 115.0 } else { 32.0 })
            .default_height(135.0)
            .frame(
                egui::Frame::new()
                    .fill(BG_CARD)
                    .inner_margin(Margin::symmetric(14, 6))
                    .stroke(Stroke::new(1.0_f32, BORDER_SUBTLE)),
            )
            .show(ctx, |ui| {
                ui.horizontal(|ui| {
                    let toggle_lbl = if self.show_logs {
                        "▼ Activity Log"
                    } else {
                        "▶ Activity Log"
                    };
                    if ui
                        .button(RichText::new(toggle_lbl).strong().size(12.5))
                        .clicked()
                    {
                        self.show_logs = !self.show_logs;
                    }
                    ui.label(
                        RichText::new(format!("({} entries)", self.logs.len()))
                            .size(11.5)
                            .color(TEXT_MUTED),
                    );
                    if let Some((banner_msg, banner_col)) = &self.status_banner {
                        ui.add_space(12.0);
                        ui.label(RichText::new(banner_msg).size(12.0).color(*banner_col));
                    }
                    ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                        if ui.small_button("Clear").clicked() {
                            self.logs.clear();
                        }
                    });
                });

                if self.show_logs {
                    ui.add_space(4.0);
                    egui::ScrollArea::vertical()
                        .id_salt("activity_log_scroll")
                        .stick_to_bottom(true)
                        .auto_shrink([false, false])
                        .show(ui, |ui| {
                            for entry in &self.logs {
                                let col = match entry.level {
                                    LogLevel::Info => Color32::from_rgb(200, 208, 224),
                                    LogLevel::Success => GREEN_OK,
                                    LogLevel::Warning => AMBER_WARN,
                                    LogLevel::Error => RED_ERR,
                                };
                                ui.horizontal(|ui| {
                                    ui.label(
                                        RichText::new(entry.timestamp.format("%H:%M:%S").to_string())
                                            .monospace()
                                            .size(11.5)
                                            .color(TEXT_MUTED),
                                    );
                                    ui.label(
                                        RichText::new(format!("[{}]", entry.source))
                                            .strong()
                                            .size(11.5)
                                            .color(col),
                                    );
                                    ui.label(
                                        RichText::new(&entry.message)
                                            .size(12.0)
                                            .color(Color32::from_rgb(230, 234, 242)),
                                    );
                                });
                            }
                        });
                }
            });
    }

    fn render_discord_column(&mut self, ui: &mut egui::Ui) {
        let status = self.discord_status.clone();
        column_card(ui, "Discord", DISCORD_ACCENT, &status, |ui| {
            // Bot Key
            ui.label(RichText::new("Discord Bot Key").strong().size(13.0));
            ui.horizontal(|ui| {
                let edit = egui::TextEdit::singleline(&mut self.config.discord_bot_key)
                    .password(!self.show_discord_key)
                    .hint_text("Paste Discord bot token...")
                    .desired_width(ui.available_width() - 62.0);
                if ui.add(edit).changed() {
                    self.persist_config();
                }
                let eye = if self.show_discord_key { "Hide" } else { "Show" };
                if ui.button(eye).clicked() {
                    self.show_discord_key = !self.show_discord_key;
                }
            });

            ui.add_space(4.0);
            ui.horizontal(|ui| {
                let connect_btn = egui::Button::new(
                    RichText::new(if self.discord_status.is_connected() {
                        "Reconnect Discord"
                    } else {
                        "Connect Discord"
                    })
                    .color(Color32::WHITE)
                    .strong(),
                )
                .fill(DISCORD_ACCENT);

                if ui.add(connect_btn).clicked() {
                    self.persist_config();
                    let _ = self.relay.cmd_tx.send(RelayCommand::ConnectDiscord {
                        token: self.config.discord_bot_key.clone(),
                    });
                }

                if self.discord_status.is_connected() && ui.button("Disconnect").clicked() {
                    let _ = self.relay.cmd_tx.send(RelayCommand::DisconnectDiscord);
                }
            });

            ui.add_space(10.0);
            ui.separator();
            ui.add_space(6.0);

            // Server Selection
            ui.horizontal(|ui| {
                ui.label(RichText::new("Discord Server").strong().size(13.0));
                ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                    ui.label(
                        RichText::new(format!("{} server(s)", self.discord_guilds.len()))
                            .size(11.5)
                            .color(TEXT_MUTED),
                    );
                });
            });

            let selected_guild_name = self
                .selected_discord_guild()
                .map(|g| g.name.clone())
                .unwrap_or_else(|| {
                    if self.discord_guilds.is_empty() {
                        "Connect bot to load servers".to_string()
                    } else {
                        "Select Discord Server...".to_string()
                    }
                });

            let mut changed_guild: Option<String> = None;
            egui::ComboBox::from_id_salt("discord_guild_combo")
                .width(ui.available_width())
                .selected_text(selected_guild_name)
                .show_ui(ui, |ui| {
                    for g in &self.discord_guilds {
                        let is_sel = self.selected_discord_guild_id.as_deref() == Some(&g.id);
                        if ui.selectable_label(is_sel, &g.name).clicked() {
                            changed_guild = Some(g.id.clone());
                        }
                    }
                });

            if let Some(gid) = changed_guild {
                self.selected_discord_guild_id = Some(gid.clone());
                self.selected_discord_channel_id = None;
                self.discord_channels.clear();
                self.persist_config();
                let _ = self.relay.cmd_tx.send(RelayCommand::LoadDiscordChannels {
                    token: self.config.discord_bot_key.clone(),
                    guild_id: gid,
                });
            }

            ui.add_space(10.0);

            // Channel & Forum Thread Selection
            ui.horizontal(|ui| {
                ui.label(
                    RichText::new("Discord Channel / Forum Thread")
                        .strong()
                        .size(13.0),
                );
                ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                    if ui
                        .small_button("↻ Refresh")
                        .on_hover_text("Reload channels and Forum Threads")
                        .clicked()
                    {
                        if let Some(gid) = self.selected_discord_guild_id.clone() {
                            let _ = self.relay.cmd_tx.send(RelayCommand::LoadDiscordChannels {
                                token: self.config.discord_bot_key.clone(),
                                guild_id: gid,
                            });
                        }
                    }
                });
            });

            ui.add(
                egui::TextEdit::singleline(&mut self.discord_channel_filter)
                    .hint_text("Filter channels or forum threads...")
                    .desired_width(ui.available_width()),
            );

            ui.add_space(4.0);
            let filter_lower = self.discord_channel_filter.to_ascii_lowercase();
            let list_height = (ui.available_height() - 16.0).max(60.0);

            egui::Frame::new()
                .fill(BG_PANEL)
                .corner_radius(CornerRadius::same(6))
                .stroke(Stroke::new(1.0_f32, BORDER_SUBTLE))
                .inner_margin(Margin::same(6))
                .show(ui, |ui| {
                    egui::ScrollArea::vertical()
                        .id_salt("discord_channels_scroll")
                        .max_height(list_height)
                        .auto_shrink([false, false])
                        .show(ui, |ui| {
                            let filtered: Vec<&DiscordChannelItem> = self
                                .discord_channels
                                .iter()
                                .filter(|c| {
                                    filter_lower.is_empty()
                                        || c.display_label()
                                            .to_ascii_lowercase()
                                            .contains(&filter_lower)
                                })
                                .collect();

                            let mut clicked_channel: Option<String> = None;
                            if filtered.is_empty() {
                                ui.label(
                                    RichText::new(if self.discord_channels.is_empty() {
                                        "No channels loaded yet."
                                    } else {
                                        "No matching channels."
                                    })
                                    .size(12.0)
                                    .color(TEXT_MUTED),
                                );
                            } else {
                                for ch in filtered {
                                    let is_sel = self.selected_discord_channel_id.as_deref()
                                        == Some(&ch.id);
                                    let label_text = if ch.is_forum_thread {
                                        RichText::new(format!("Forum 🧵 {}", ch.display_label()))
                                            .size(12.5)
                                    } else {
                                        RichText::new(ch.display_label()).size(12.5)
                                    };
                                    if ui.selectable_label(is_sel, label_text).clicked() {
                                        clicked_channel = Some(ch.id.clone());
                                    }
                                }
                            }
                            if let Some(cid) = clicked_channel {
                                self.selected_discord_channel_id = Some(cid);
                                self.persist_config();
                            }
                        });
                });
        });
    }

    fn render_stoat_column(&mut self, ui: &mut egui::Ui) {
        let status = self.stoat_status.clone();
        column_card(ui, "Stoat.chat", STOAT_ACCENT, &status, |ui| {
            // Bot Key
            ui.label(RichText::new("Stoat Bot Key").strong().size(13.0));
            ui.horizontal(|ui| {
                let edit = egui::TextEdit::singleline(&mut self.config.stoat_bot_key)
                    .password(!self.show_stoat_key)
                    .hint_text("Paste Stoat bot token...")
                    .desired_width(ui.available_width() - 62.0);
                if ui.add(edit).changed() {
                    self.persist_config();
                }
                let eye = if self.show_stoat_key { "Hide" } else { "Show" };
                if ui.button(eye).clicked() {
                    self.show_stoat_key = !self.show_stoat_key;
                }
            });

            ui.add_space(4.0);
            ui.horizontal(|ui| {
                let connect_btn = egui::Button::new(
                    RichText::new(if self.stoat_status.is_connected() {
                        "Reconnect Stoat"
                    } else {
                        "Connect Stoat"
                    })
                    .color(Color32::WHITE)
                    .strong(),
                )
                .fill(STOAT_ACCENT);

                if ui.add(connect_btn).clicked() {
                    self.persist_config();
                    let _ = self.relay.cmd_tx.send(RelayCommand::ConnectStoat {
                        token: self.config.stoat_bot_key.clone(),
                        api_url: self.config.stoat_api_url.clone(),
                    });
                }

                if self.stoat_status.is_connected() && ui.button("Disconnect").clicked() {
                    let _ = self.relay.cmd_tx.send(RelayCommand::DisconnectStoat);
                }
            });

            ui.add_space(10.0);
            ui.separator();
            ui.add_space(6.0);

            // Stoat Server Selection
            ui.horizontal(|ui| {
                ui.label(RichText::new("Stoat Server").strong().size(13.0));
                ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                    ui.label(
                        RichText::new(format!("{} server(s)", self.stoat_servers.len()))
                            .size(11.5)
                            .color(TEXT_MUTED),
                    );
                });
            });

            let selected_server_name = self
                .selected_stoat_server()
                .map(|s| s.name.clone())
                .unwrap_or_else(|| {
                    if self.stoat_servers.is_empty() {
                        "Connect bot to load servers".to_string()
                    } else {
                        "Select Stoat Server...".to_string()
                    }
                });

            let mut changed_srv: Option<String> = None;
            egui::ComboBox::from_id_salt("stoat_server_combo")
                .width(ui.available_width())
                .selected_text(selected_server_name)
                .show_ui(ui, |ui| {
                    for s in &self.stoat_servers {
                        let is_sel = self.selected_stoat_server_id.as_deref() == Some(&s.id);
                        if ui.selectable_label(is_sel, &s.name).clicked() {
                            changed_srv = Some(s.id.clone());
                        }
                    }
                });

            if let Some(sid) = changed_srv {
                self.selected_stoat_server_id = Some(sid.clone());
                self.selected_stoat_channel_id = self
                    .stoat_channels
                    .iter()
                    .find(|c| c.server_id.as_deref() == Some(&sid))
                    .map(|c| c.id.clone());
                self.persist_config();
            }

            ui.add_space(10.0);

            // Stoat Channel Selection
            ui.horizontal(|ui| {
                ui.label(RichText::new("Stoat Channel").strong().size(13.0));
            });

            ui.add(
                egui::TextEdit::singleline(&mut self.stoat_channel_filter)
                    .hint_text("Filter Stoat channels...")
                    .desired_width(ui.available_width()),
            );

            ui.add_space(4.0);
            let filter_lower = self.stoat_channel_filter.to_ascii_lowercase();
            let list_height = (ui.available_height() - 16.0).max(60.0);

            egui::Frame::new()
                .fill(BG_PANEL)
                .corner_radius(CornerRadius::same(6))
                .stroke(Stroke::new(1.0_f32, BORDER_SUBTLE))
                .inner_margin(Margin::same(6))
                .show(ui, |ui| {
                    egui::ScrollArea::vertical()
                        .id_salt("stoat_channels_scroll")
                        .max_height(list_height)
                        .auto_shrink([false, false])
                        .show(ui, |ui| {
                            let filtered: Vec<&StoatChannelItem> = self
                                .stoat_channels
                                .iter()
                                .filter(|c| {
                                    c.server_id == self.selected_stoat_server_id
                                        && (filter_lower.is_empty()
                                            || c.display_label()
                                                .to_ascii_lowercase()
                                                .contains(&filter_lower))
                                })
                                .collect();

                            let mut clicked_channel: Option<String> = None;
                            if filtered.is_empty() {
                                ui.label(
                                    RichText::new(if self.stoat_channels.is_empty() {
                                        "No channels loaded yet."
                                    } else {
                                        "No matching channels in this server."
                                    })
                                    .size(12.0)
                                    .color(TEXT_MUTED),
                                );
                            } else {
                                for ch in filtered {
                                    let is_sel = self.selected_stoat_channel_id.as_deref()
                                        == Some(&ch.id);
                                    if ui
                                        .selectable_label(
                                            is_sel,
                                            RichText::new(ch.display_label()).size(12.5),
                                        )
                                        .clicked()
                                    {
                                        clicked_channel = Some(ch.id.clone());
                                    }
                                }
                            }
                            if let Some(cid) = clicked_channel {
                                self.selected_stoat_channel_id = Some(cid);
                                self.persist_config();
                            }
                        });
                });
        });
    }

    fn render_links_column(&mut self, ui: &mut egui::Ui) {
        let total = self.config.links.len();
        let active_count = self.config.links.iter().filter(|l| l.enabled).count();
        let dc_mb = self.config.discord_max_mb;
        let st_mb = self.config.stoat_max_mb;

        egui::Frame::new()
            .fill(BG_CARD)
            .corner_radius(CornerRadius::same(10))
            .stroke(Stroke::new(1.0_f32, BORDER_SUBTLE))
            .inner_margin(Margin::same(12))
            .show(ui, |ui| {
                let inner = ui.available_size();
                ui.set_min_size(inner);
                ui.set_max_width(inner.x);

                ui.horizontal(|ui| {
                    ui.label(
                        RichText::new("Active Channel Links / Connections")
                            .size(15.5)
                            .strong()
                            .color(Color32::WHITE),
                    );
                    ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                        pill_badge(
                            ui,
                            &format!("{} active / {} total", active_count, total),
                            if active_count > 0 { GREEN_OK } else { TEXT_MUTED },
                        );
                    });
                });

                ui.add_space(4.0);
                ui.add(
                    egui::Label::new(
                        RichText::new(format!(
                            "Checked links relay text, images, videos (auto-shrunk under {:.0}MB Discord / {:.0}MB Stoat), files, and Discord Forum Threads both ways with Masquerade.",
                            dc_mb, st_mb
                        ))
                        .size(11.5)
                        .color(TEXT_MUTED),
                    )
                    .wrap(),
                );
                ui.add_space(8.0);
                ui.separator();
                ui.add_space(8.0);

                if self.config.links.is_empty() {
                    egui::Frame::new()
                        .fill(BG_PANEL)
                        .corner_radius(CornerRadius::same(8))
                        .stroke(Stroke::new(1.0_f32, BORDER_SUBTLE))
                        .inner_margin(Margin::same(16))
                        .show(ui, |ui| {
                            ui.set_max_width(ui.available_width());
                            ui.vertical_centered(|ui| {
                                ui.add_space(12.0);
                                ui.label(
                                    RichText::new("No Channel Links Yet")
                                        .size(14.5)
                                        .strong()
                                        .color(Color32::WHITE),
                                );
                                ui.add_space(6.0);
                                ui.add(
                                    egui::Label::new(
                                        RichText::new(
                                            "1. Connect your Discord Bot Key and Stoat Bot Key\n2. Pick a Server and Channel on each side\n3. Click [Add Link / Connection] to start relaying",
                                        )
                                        .size(12.5)
                                        .color(TEXT_MUTED),
                                    )
                                    .wrap(),
                                );
                                ui.add_space(12.0);
                            });
                        });
                    return;
                }

                let mut toggle_changed = false;
                let mut delete_idx: Option<usize> = None;

                egui::ScrollArea::vertical()
                    .id_salt("active_links_scroll")
                    .auto_shrink([false, false])
                    .show(ui, |ui| {
                        for (idx, link) in self.config.links.iter_mut().enumerate() {
                            let row_stroke = if link.enabled {
                                Stroke::new(1.0_f32, Color32::from_rgb(72, 92, 130))
                            } else {
                                Stroke::new(1.0_f32, BORDER_SUBTLE)
                            };

                            egui::Frame::new()
                                .fill(BG_ROW)
                                .corner_radius(CornerRadius::same(8))
                                .stroke(row_stroke)
                                .inner_margin(Margin::symmetric(10, 8))
                                .show(ui, |ui| {
                                    ui.horizontal(|ui| {
                                        // Activated Checkbox
                                        if ui
                                            .checkbox(&mut link.enabled, "")
                                            .on_hover_text("Enable or pause this channel relay")
                                            .changed()
                                        {
                                            toggle_changed = true;
                                        }

                                        // Discord Server / Channel <-> Stoat Server / Channel
                                        ui.vertical(|ui| {
                                            ui.horizontal_wrapped(|ui| {
                                                ui.label(
                                                    RichText::new(&link.discord_channel_name)
                                                        .strong()
                                                        .size(13.0)
                                                        .color(DISCORD_ACCENT),
                                                );
                                                ui.label(
                                                    RichText::new("<->")
                                                        .strong()
                                                        .size(13.0)
                                                        .color(if link.enabled {
                                                            GREEN_OK
                                                        } else {
                                                            TEXT_MUTED
                                                        }),
                                                );
                                                ui.label(
                                                    RichText::new(format!(
                                                        "#{}",
                                                        link.stoat_channel_name
                                                    ))
                                                    .strong()
                                                    .size(13.0)
                                                    .color(STOAT_ACCENT),
                                                );
                                            });
                                            ui.horizontal(|ui| {
                                                let meta = if link.discord_is_thread {
                                                    format!(
                                                        "{} (Forum Thread) ↔ {} • {} relayed",
                                                        link.discord_guild_name,
                                                        link.stoat_server_name,
                                                        link.relayed_count
                                                    )
                                                } else {
                                                    format!(
                                                        "{} ↔ {} • {} relayed",
                                                        link.discord_guild_name,
                                                        link.stoat_server_name,
                                                        link.relayed_count
                                                    )
                                                };
                                                ui.label(
                                                    RichText::new(meta)
                                                        .size(11.0)
                                                        .color(TEXT_MUTED),
                                                );
                                            });
                                        });

                                        // Delete Button on the right
                                        ui.with_layout(
                                            egui::Layout::right_to_left(egui::Align::Center),
                                            |ui| {
                                                let del_btn = egui::Button::new(
                                                    RichText::new("Delete")
                                                        .size(12.0)
                                                        .color(Color32::WHITE),
                                                )
                                                .fill(Color32::from_rgb(160, 52, 58));
                                                if ui.add(del_btn).clicked() {
                                                    delete_idx = Some(idx);
                                                }
                                            },
                                        );
                                    });
                                });
                            ui.add_space(6.0);
                        }
                    });

                if let Some(idx) = delete_idx {
                    let removed = self.config.links.remove(idx);
                    self.push_log(LogEntry::new(
                        LogLevel::Info,
                        "Links",
                        format!(
                            "Deleted link: {} <-> #{}",
                            removed.discord_channel_name, removed.stoat_channel_name
                        ),
                    ));
                    toggle_changed = true;
                }

                if toggle_changed {
                    let _ = self
                        .relay
                        .cmd_tx
                        .send(RelayCommand::UpdateLinks(self.config.links.clone()));
                    self.persist_config();
                }
            });
    }

    fn render_settings_window(&mut self, ctx: &egui::Context) {
        if !self.show_settings {
            return;
        }
        let mut open = self.show_settings;
        let mut limits_changed = false;
        let mut config_changed = false;

        egui::Window::new("Relay Settings")
            .open(&mut open)
            .resizable(false)
            .collapsible(false)
            .default_width(470.0)
            .show(ctx, |ui| {
                ui.label(RichText::new("Stoat API Base URL").strong());
                if ui
                    .text_edit_singleline(&mut self.config.stoat_api_url)
                    .changed()
                {
                    config_changed = true;
                }
                ui.label(
                    RichText::new("Default: https://api.stoat.chat")
                        .size(11.5)
                        .color(TEXT_MUTED),
                );

                ui.add_space(10.0);
                ui.label(RichText::new("FFmpeg Executable Path (optional)").strong());
                ui.horizontal(|ui| {
                    let edit = egui::TextEdit::singleline(&mut self.config.ffmpeg_path)
                        .hint_text("Leave blank to auto-detect ffmpeg in PATH or app folder")
                        .desired_width(340.0);
                    if ui.add(edit).changed() {
                        config_changed = true;
                    }
                    if ui.button("Re-check").clicked() {
                        let _ = self
                            .relay
                            .cmd_tx
                            .send(RelayCommand::CheckFfmpeg(self.config.ffmpeg_path.clone()));
                    }
                });
                ui.label(
                    RichText::new(&self.ffmpeg_status.version_summary)
                        .size(11.5)
                        .color(if self.ffmpeg_status.available {
                            GREEN_OK
                        } else {
                            AMBER_WARN
                        }),
                );

                ui.add_space(12.0);
                ui.separator();
                ui.add_space(8.0);

                ui.horizontal(|ui| {
                    ui.label(
                        RichText::new("FFmpeg Auto-Shrink Size Limits")
                            .strong()
                            .size(13.5),
                    );
                    ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                        if ui.small_button("Reset to 20 MB").clicked() {
                            self.config.discord_max_mb = 20.0;
                            self.config.stoat_max_mb = 20.0;
                            limits_changed = true;
                        }
                    });
                });
                ui.add_space(6.0);

                egui::Grid::new("size_limits_grid")
                    .num_columns(2)
                    .spacing([12.0, 8.0])
                    .show(ui, |ui| {
                        ui.label(
                            RichText::new("Discord Max Upload Size:")
                                .color(DISCORD_ACCENT)
                                .strong(),
                        );
                        if ui
                            .add(
                                egui::DragValue::new(&mut self.config.discord_max_mb)
                                    .range(1.0..=500.0)
                                    .speed(0.5)
                                    .suffix(" MB")
                                    .max_decimals(1),
                            )
                            .changed()
                        {
                            limits_changed = true;
                        }
                        ui.end_row();

                        ui.label(
                            RichText::new("Stoat Max Upload Size:")
                                .color(STOAT_ACCENT)
                                .strong(),
                        );
                        if ui
                            .add(
                                egui::DragValue::new(&mut self.config.stoat_max_mb)
                                    .range(1.0..=500.0)
                                    .speed(0.5)
                                    .suffix(" MB")
                                    .max_decimals(1),
                            )
                            .changed()
                        {
                            limits_changed = true;
                        }
                        ui.end_row();
                    });

                ui.add_space(6.0);
                ui.add(
                    egui::Label::new(
                        RichText::new("Videos exceeding a destination service's limit are automatically transcoded with ffmpeg to fit under that limit before uploading.")
                            .size(11.5)
                            .color(TEXT_MUTED),
                    )
                    .wrap(),
                );
            });

        if limits_changed {
            let _ = self.relay.cmd_tx.send(RelayCommand::UpdateSizeLimits {
                discord_max_mb: self.config.discord_max_mb,
                stoat_max_mb: self.config.stoat_max_mb,
            });
            config_changed = true;
        }
        if config_changed {
            self.persist_config();
        }
        self.show_settings = open;
    }
}

impl eframe::App for RelayApp {
    fn update(&mut self, ctx: &egui::Context, _frame: &mut eframe::Frame) {
        self.poll_events();
        self.render_top_bar(ctx);
        self.render_bottom_logs(ctx);

        egui::CentralPanel::default()
            .frame(
                egui::Frame::new()
                    .fill(BG_PANEL)
                    .inner_margin(Margin::same(12)),
            )
            .show(ctx, |ui| {
                let avail = ui.available_size();
                let gap = 12.0_f32;
                let setup_col_w = ((avail.x - gap * 2.0) * 0.285).floor().max(220.0);
                let total_setup_w = setup_col_w * 2.0 + gap;
                let links_col_w = (avail.x - total_setup_w - gap).floor().max(260.0);
                let add_bar_h = 58.0_f32;
                let setup_col_h = (avail.y - add_bar_h - gap).floor().max(180.0);

                ui.spacing_mut().item_spacing = Vec2::new(gap, gap);

                ui.horizontal_top(|ui| {
                    // Left + Middle Setup Columns & Add Button below them
                    ui.allocate_ui_with_layout(
                        Vec2::new(total_setup_w, avail.y),
                        egui::Layout::top_down(egui::Align::Min),
                        |ui| {
                            ui.spacing_mut().item_spacing = Vec2::new(gap, gap);

                            ui.allocate_ui_with_layout(
                                Vec2::new(total_setup_w, setup_col_h),
                                egui::Layout::left_to_right(egui::Align::Min),
                                |ui| {
                                    ui.spacing_mut().item_spacing = Vec2::new(gap, gap);
                                    ui.allocate_ui_with_layout(
                                        Vec2::new(setup_col_w, setup_col_h),
                                        egui::Layout::top_down(egui::Align::Min),
                                        |ui| {
                                            self.render_discord_column(ui);
                                        },
                                    );
                                    ui.allocate_ui_with_layout(
                                        Vec2::new(setup_col_w, setup_col_h),
                                        egui::Layout::top_down(egui::Align::Min),
                                        |ui| {
                                            self.render_stoat_column(ui);
                                        },
                                    );
                                },
                            );

                            // Add Link / Connection Bar
                            ui.allocate_ui_with_layout(
                                Vec2::new(total_setup_w, add_bar_h),
                                egui::Layout::top_down(egui::Align::Min),
                                |ui| {
                                    egui::Frame::new()
                                        .fill(BG_CARD)
                                        .corner_radius(CornerRadius::same(10))
                                        .stroke(Stroke::new(1.0_f32, BORDER_SUBTLE))
                                        .inner_margin(Margin::symmetric(12, 8))
                                        .show(ui, |ui| {
                                            let inner = ui.available_size();
                                            ui.set_min_size(inner);
                                            ui.set_max_size(inner);

                                            ui.horizontal(|ui| {
                                                let dc_preview = self
                                                    .selected_discord_channel()
                                                    .map(|c| c.display_label())
                                                    .unwrap_or_else(|| {
                                                        "No Discord channel".to_string()
                                                    });
                                                let st_preview = self
                                                    .selected_stoat_channel()
                                                    .map(|c| c.display_label())
                                                    .unwrap_or_else(|| {
                                                        "No Stoat channel".to_string()
                                                    });

                                                let btn_w = 195.0_f32;
                                                let text_w = (inner.x - btn_w - 12.0).max(120.0);

                                                ui.allocate_ui_with_layout(
                                                    Vec2::new(text_w, inner.y),
                                                    egui::Layout::top_down(egui::Align::Min),
                                                    |ui| {
                                                        ui.label(
                                                            RichText::new("Selected Pair:")
                                                                .size(11.0)
                                                                .color(TEXT_MUTED),
                                                        );
                                                        ui.add(
                                                            egui::Label::new(
                                                                RichText::new(format!(
                                                                    "{}  ↔  {}",
                                                                    dc_preview, st_preview
                                                                ))
                                                                .size(12.5)
                                                                .strong()
                                                                .color(Color32::WHITE),
                                                            )
                                                            .truncate(),
                                                        );
                                                    },
                                                );

                                                ui.with_layout(
                                                    egui::Layout::right_to_left(
                                                        egui::Align::Center,
                                                    ),
                                                    |ui| {
                                                        let can_add = self
                                                            .selected_discord_guild()
                                                            .is_some()
                                                            && self
                                                                .selected_discord_channel()
                                                                .is_some()
                                                            && self
                                                                .selected_stoat_server()
                                                                .is_some()
                                                            && self
                                                                .selected_stoat_channel()
                                                                .is_some();

                                                        let add_btn = egui::Button::new(
                                                            RichText::new(
                                                                " + Add Link / Connection ",
                                                            )
                                                            .size(13.0)
                                                            .strong()
                                                            .color(Color32::WHITE),
                                                        )
                                                        .fill(if can_add {
                                                            GREEN_OK
                                                        } else {
                                                            Color32::from_rgb(65, 72, 88)
                                                        })
                                                        .min_size(Vec2::new(0.0, 32.0));

                                                        if ui.add_enabled(can_add, add_btn).clicked()
                                                        {
                                                            self.try_add_link();
                                                        }
                                                    },
                                                );
                                            });
                                        });
                                },
                            );
                        },
                    );

                    // Third Column: Active Channel Links
                    ui.allocate_ui_with_layout(
                        Vec2::new(links_col_w, avail.y),
                        egui::Layout::top_down(egui::Align::Min),
                        |ui| {
                            self.render_links_column(ui);
                        },
                    );
                });
            });

        self.render_settings_window(ctx);
        self.handle_screenshot_lifecycle(ctx);
    }
}

fn column_card(
    ui: &mut egui::Ui,
    title: &str,
    accent: Color32,
    status: &ConnectionStatus,
    body: impl FnOnce(&mut egui::Ui),
) {
    egui::Frame::new()
        .fill(BG_CARD)
        .corner_radius(CornerRadius::same(10))
        .stroke(Stroke::new(1.0_f32, BORDER_SUBTLE))
        .inner_margin(Margin::same(12))
        .show(ui, |ui| {
            let inner = ui.available_size();
            ui.set_min_size(inner);
            ui.set_max_size(inner);

            ui.horizontal(|ui| {
                ui.label(RichText::new("●").size(14.0).color(accent));
                ui.label(
                    RichText::new(title)
                        .size(16.0)
                        .strong()
                        .color(Color32::WHITE),
                );
                ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                    let st_color = match status {
                        ConnectionStatus::Connected { .. } => GREEN_OK,
                        ConnectionStatus::Connecting => AMBER_WARN,
                        ConnectionStatus::Error(_) => RED_ERR,
                        ConnectionStatus::Disconnected => TEXT_MUTED,
                    };
                    ui.label(RichText::new(status.label()).size(11.5).color(st_color));
                });
            });

            ui.add_space(8.0);
            body(ui);
        });
}

fn status_pill(ui: &mut egui::Ui, name: &str, status: &ConnectionStatus) {
    let (col, text) = match status {
        ConnectionStatus::Connected { bot_name, .. } => {
            (GREEN_OK, format!("{}: @{}", name, bot_name))
        }
        ConnectionStatus::Connecting => (AMBER_WARN, format!("{}: Connecting...", name)),
        ConnectionStatus::Error(_) => (RED_ERR, format!("{}: Error", name)),
        ConnectionStatus::Disconnected => (TEXT_MUTED, format!("{}: Offline", name)),
    };
    pill_badge(ui, &text, col);
}

fn pill_badge(ui: &mut egui::Ui, text: &str, color: Color32) {
    egui::Frame::new()
        .fill(Color32::from_rgba_unmultiplied(
            color.r(),
            color.g(),
            color.b(),
            28,
        ))
        .corner_radius(CornerRadius::same(12))
        .stroke(Stroke::new(
            1.0_f32,
            Color32::from_rgba_unmultiplied(color.r(), color.g(), color.b(), 95),
        ))
        .inner_margin(Margin::symmetric(9, 3))
        .show(ui, |ui| {
            ui.label(RichText::new(text).size(11.5).color(color).strong());
        });
}

fn append_bounded_log(logs: &mut Vec<LogEntry>, entry: LogEntry) {
    logs.push(entry);
    if logs.len() > MAX_ACTIVITY_LOGS {
        let drain_count = logs.len() - MAX_ACTIVITY_LOGS;
        logs.drain(0..drain_count);
    }
}

fn apply_theme(ctx: &egui::Context) {
    let mut visuals = egui::Visuals::dark();
    visuals.window_fill = BG_CARD;
    visuals.panel_fill = BG_PANEL;
    visuals.extreme_bg_color = Color32::from_rgb(17, 19, 25);
    visuals.widgets.noninteractive.bg_fill = BG_CARD;
    visuals.widgets.inactive.bg_fill = BG_ROW;
    visuals.widgets.hovered.bg_fill = Color32::from_rgb(48, 55, 70);
    visuals.widgets.active.bg_fill = DISCORD_ACCENT;
    visuals.selection.bg_fill = Color32::from_rgba_unmultiplied(88, 101, 242, 120);
    visuals.widgets.noninteractive.fg_stroke = Stroke::new(1.0_f32, Color32::from_rgb(225, 230, 240));
    ctx.set_visuals(visuals);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_activity_log_cap_drops_oldest() {
        let mut logs = Vec::new();
        for i in 0..250 {
            append_bounded_log(&mut logs, LogEntry::new(LogLevel::Info, "Test", format!("msg {}", i)));
        }
        assert_eq!(logs.len(), 200);
        assert_eq!(logs.first().unwrap().message, "msg 50");
        assert_eq!(logs.last().unwrap().message, "msg 249");
    }
}
