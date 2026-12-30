#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

mod config;
mod discord;
mod ffmpeg;
mod models;
mod relay;
mod stoat;
mod sync_state;
mod ui;

use crate::config::load_config;
use crate::ui::RelayApp;
use eframe::egui;
use std::path::PathBuf;

fn parse_screenshot_arg() -> Option<PathBuf> {
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        if arg == "--screenshot" {
            if let Some(p) = args.next() {
                return Some(PathBuf::from(p));
            }
        } else if let Some(rest) = arg.strip_prefix("--screenshot=") {
            if !rest.is_empty() {
                return Some(PathBuf::from(rest));
            }
        }
    }
    None
}

fn main() -> eframe::Result<()> {
    let screenshot_path = parse_screenshot_arg();
    let is_screenshot = screenshot_path.is_some();
    let cfg = load_config();

    let mut viewport = egui::ViewportBuilder::default()
        .with_title("Discord <-> Stoat Relay")
        .with_inner_size([1240.0, 760.0])
        .with_min_inner_size([960.0, 620.0]);

    if let Ok(icon) = eframe::icon_data::from_png_bytes(include_bytes!("../assets/icon.png")) {
        viewport = viewport.with_icon(std::sync::Arc::new(icon));
    }

    if is_screenshot {
        viewport = viewport.with_active(false);
        #[cfg(target_os = "windows")]
        {
            viewport = viewport.with_window_level(egui::WindowLevel::AlwaysOnBottom);
        }
    }

    #[allow(unused_mut)]
    let mut options = eframe::NativeOptions {
        viewport,
        ..Default::default()
    };

    #[cfg(target_os = "macos")]
    if is_screenshot {
        options.event_loop_builder = Some(Box::new(|builder| {
            use eframe::winit::platform::macos::EventLoopBuilderExtMacOS;
            builder.with_activate_ignoring_other_apps(false);
        }));
    }

    eframe::run_native(
        "Discord <-> Stoat Relay",
        options,
        Box::new(move |cc| Ok(Box::new(RelayApp::new(cc, cfg, screenshot_path)))),
    )
}
