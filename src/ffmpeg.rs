use crate::models::FfmpegStatus;
use std::path::{Path, PathBuf};
use std::process::Command;

#[cfg(target_os = "windows")]
use std::os::windows::process::CommandExt;

#[cfg(target_os = "windows")]
const CREATE_NO_WINDOW: u32 = 0x0800_0000;

fn apply_platform_flags(cmd: &mut Command) {
    #[cfg(target_os = "windows")]
    {
        cmd.creation_flags(CREATE_NO_WINDOW);
    }
    #[cfg(not(target_os = "windows"))]
    {
        let _ = cmd;
    }
}

pub fn detect_ffmpeg(custom_path: &str) -> FfmpegStatus {
    let mut candidates: Vec<String> = Vec::new();
    let trimmed = custom_path.trim();
    if !trimmed.is_empty() {
        candidates.push(trimmed.to_string());
    }

    if let Ok(exe_path) = std::env::current_exe() {
        if let Some(dir) = exe_path.parent() {
            let local_name = if cfg!(target_os = "windows") {
                "ffmpeg.exe"
            } else {
                "ffmpeg"
            };
            let local = dir.join(local_name);
            if local.exists() {
                candidates.push(local.to_string_lossy().to_string());
            }
        }
    }

    candidates.push(if cfg!(target_os = "windows") {
        "ffmpeg.exe".to_string()
    } else {
        "ffmpeg".to_string()
    });
    if cfg!(target_os = "windows") {
        candidates.push("ffmpeg".to_string());
    }

    for candidate in candidates {
        let mut cmd = Command::new(&candidate);
        cmd.arg("-version");
        apply_platform_flags(&mut cmd);
        if let Ok(output) = cmd.output() {
            if output.status.success() {
                let stdout = String::from_utf8_lossy(&output.stdout);
                let first_line = stdout.lines().next().unwrap_or("ffmpeg detected").trim();
                let ffprobe = find_ffprobe(&candidate);
                return FfmpegStatus {
                    available: true,
                    ffmpeg_exe: candidate,
                    ffprobe_exe: ffprobe,
                    version_summary: first_line.to_string(),
                };
            }
        }
    }

    FfmpegStatus {
        available: false,
        ffmpeg_exe: String::new(),
        ffprobe_exe: None,
        version_summary: "ffmpeg not found in PATH or custom path".to_string(),
    }
}

fn find_ffprobe(ffmpeg_exe: &str) -> Option<String> {
    let mut candidates = Vec::new();
    let p = Path::new(ffmpeg_exe);
    if let Some(parent) = p.parent() {
        if !parent.as_os_str().is_empty() {
            let name = if cfg!(target_os = "windows") {
                "ffprobe.exe"
            } else {
                "ffprobe"
            };
            candidates.push(parent.join(name).to_string_lossy().to_string());
        }
    }
    candidates.push(if cfg!(target_os = "windows") {
        "ffprobe.exe".to_string()
    } else {
        "ffprobe".to_string()
    });

    for cand in candidates {
        let mut cmd = Command::new(&cand);
        cmd.arg("-version");
        apply_platform_flags(&mut cmd);
        if let Ok(out) = cmd.output() {
            if out.status.success() {
                return Some(cand);
            }
        }
    }
    None
}

pub fn is_video_attachment(filename: &str, content_type: Option<&str>) -> bool {
    if let Some(ct) = content_type {
        if ct.to_ascii_lowercase().starts_with("video/") {
            return true;
        }
    }
    let lower = filename.to_ascii_lowercase();
    [
        ".mp4", ".mov", ".mkv", ".webm", ".avi", ".m4v", ".flv", ".wmv", ".mpeg", ".mpg", ".3gp",
        ".ts",
    ]
    .iter()
    .any(|ext| lower.ends_with(ext))
}

fn probe_duration_secs(ffmpeg: &FfmpegStatus, input_path: &Path) -> Option<f64> {
    if let Some(ffprobe) = &ffmpeg.ffprobe_exe {
        let mut cmd = Command::new(ffprobe);
        cmd.args([
            "-v",
            "error",
            "-show_entries",
            "format=duration",
            "-of",
            "default=noprint_wrappers=1:nokey=1",
        ])
        .arg(input_path);
        apply_platform_flags(&mut cmd);
        if let Ok(out) = cmd.output() {
            if out.status.success() {
                let s = String::from_utf8_lossy(&out.stdout);
                if let Ok(d) = s.trim().parse::<f64>() {
                    if d > 0.1 {
                        return Some(d);
                    }
                }
            }
        }
    }

    // Fallback: parse "Duration: HH:MM:SS.xx" from `ffmpeg -i <input>`
    let mut cmd = Command::new(&ffmpeg.ffmpeg_exe);
    cmd.arg("-i").arg(input_path);
    apply_platform_flags(&mut cmd);
    if let Ok(out) = cmd.output() {
        let stderr = String::from_utf8_lossy(&out.stderr);
        if let Some(d) = parse_ffmpeg_duration_str(&stderr) {
            return Some(d);
        }
    }
    None
}

pub fn parse_ffmpeg_duration_str(stderr: &str) -> Option<f64> {
    let idx = stderr.find("Duration:")?;
    let rest = stderr[idx + "Duration:".len()..].trim_start();
    let token = rest.split(',').next()?.trim();
    let mut parts = token.split(':');
    let hours: f64 = parts.next()?.parse().ok()?;
    let mins: f64 = parts.next()?.parse().ok()?;
    let secs: f64 = parts.next()?.parse().ok()?;
    let total = hours * 3600.0 + mins * 60.0 + secs;
    if total > 0.05 {
        Some(total)
    } else {
        None
    }
}

fn run_ffmpeg_encode(
    ffmpeg_exe: &str,
    input_path: &Path,
    output_path: &Path,
    video_kbps: u64,
    audio_kbps: u64,
    max_width: u32,
) -> Result<(), String> {
    let vf = format!("scale='min({},iw)':-2", max_width);
    let bv = format!("{}k", video_kbps);
    let maxrate = format!("{}k", (video_kbps * 12) / 10);
    let bufsize = format!("{}k", video_kbps * 2);
    let ba = format!("{}k", audio_kbps);

    let mut cmd = Command::new(ffmpeg_exe);
    cmd.arg("-y")
        .arg("-i")
        .arg(input_path)
        .args([
            "-c:v",
            "libx264",
            "-preset",
            "fast",
            "-pix_fmt",
            "yuv420p",
            "-b:v",
            &bv,
            "-maxrate",
            &maxrate,
            "-bufsize",
            &bufsize,
            "-vf",
            &vf,
            "-c:a",
            "aac",
            "-b:a",
            &ba,
            "-ac",
            "2",
            "-movflags",
            "+faststart",
        ])
        .arg(output_path);
    apply_platform_flags(&mut cmd);

    let out = cmd
        .output()
        .map_err(|e| format!("Failed running ffmpeg: {}", e))?;
    if !out.status.success() {
        let stderr = String::from_utf8_lossy(&out.stderr);
        let tail: String = stderr
            .lines()
            .rev()
            .take(5)
            .collect::<Vec<_>>()
            .into_iter()
            .rev()
            .collect::<Vec<_>>()
            .join(" | ");
        return Err(format!("ffmpeg exited with error: {}", tail));
    }
    Ok(())
}

pub fn maybe_shrink_video_blocking(
    ffmpeg: &FfmpegStatus,
    bytes: Vec<u8>,
    filename: &str,
    content_type: Option<&str>,
    max_bytes: usize,
) -> Result<(Vec<u8>, String, Option<String>), String> {
    let original_size = bytes.len();
    let max_mb = max_bytes as f64 / 1_000_000.0;
    if original_size <= max_bytes {
        return Ok((bytes, filename.to_string(), None));
    }

    if !is_video_attachment(filename, content_type) {
        return Err(format!(
            "File '{}' is {:.2} MB (over {:.1} MB limit) and is not a video",
            filename,
            original_size as f64 / 1_000_000.0,
            max_mb
        ));
    }

    if !ffmpeg.available {
        return Err(format!(
            "Video '{}' is {:.2} MB (> {:.1} MB) but ffmpeg is not available",
            filename,
            original_size as f64 / 1_000_000.0,
            max_mb
        ));
    }

    let tmp_dir = tempfile::tempdir().map_err(|e| format!("Temp dir error: {}", e))?;
    let input_ext = Path::new(filename)
        .extension()
        .and_then(|e| e.to_str())
        .unwrap_or("mp4");
    let input_path: PathBuf = tmp_dir.path().join(format!("input.{}", input_ext));
    let output_path: PathBuf = tmp_dir.path().join("output.mp4");

    std::fs::write(&input_path, &bytes)
        .map_err(|e| format!("Failed writing temp video input: {}", e))?;

    let duration = probe_duration_secs(ffmpeg, &input_path).unwrap_or(60.0).max(1.0);

    // Target 91% of max_bytes so container overhead stays comfortably under the limit
    let target_bytes: f64 = (max_bytes as f64) * 0.91;
    let total_kbps = ((target_bytes * 8.0) / (duration * 1000.0)).max(120.0);
    let audio_kbps: u64 = if total_kbps > 500.0 {
        96
    } else if total_kbps > 240.0 {
        64
    } else {
        48
    };
    let video_kbps: u64 = (total_kbps as u64).saturating_sub(audio_kbps).max(75);

    run_ffmpeg_encode(
        &ffmpeg.ffmpeg_exe,
        &input_path,
        &output_path,
        video_kbps,
        audio_kbps,
        1280,
    )?;

    let mut out_bytes = std::fs::read(&output_path)
        .map_err(|e| format!("Failed reading compressed video: {}", e))?;

    // Safety second pass if still > 98.5% of max_bytes
    let retry_threshold = ((max_bytes as f64) * 0.985) as usize;
    if out_bytes.len() > retry_threshold {
        let retry_video_kbps = ((video_kbps as f64) * 0.65) as u64;
        let retry_audio_kbps = audio_kbps.min(64);
        run_ffmpeg_encode(
            &ffmpeg.ffmpeg_exe,
            &input_path,
            &output_path,
            retry_video_kbps.max(60),
            retry_audio_kbps,
            854,
        )? ;
        out_bytes = std::fs::read(&output_path)
            .map_err(|e| format!("Failed reading second-pass video: {}", e))?;
    }

    if out_bytes.len() > max_bytes {
        return Err(format!(
            "Compressed video '{}' is still {:.2} MB (over {:.1} MB limit)",
            filename,
            out_bytes.len() as f64 / 1_000_000.0,
            max_mb
        ));
    }

    let stem = Path::new(filename)
        .file_stem()
        .and_then(|s| s.to_str())
        .unwrap_or("video");
    let new_filename = format!("{}.mp4", stem);
    let summary = format!(
        "Shrank video '{}' from {:.2} MB to {:.2} MB via ffmpeg",
        filename,
        original_size as f64 / 1_000_000.0,
        out_bytes.len() as f64 / 1_000_000.0
    );

    Ok((out_bytes, new_filename, Some(summary)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_video_detection() {
        assert!(is_video_attachment("clip.mp4", None));
        assert!(is_video_attachment("recording.MKV", None));
        assert!(is_video_attachment("blob", Some("video/webm")));
        assert!(!is_video_attachment("photo.png", Some("image/png")));
        assert!(!is_video_attachment("archive.zip", None));
    }

    #[test]
    fn test_parse_duration() {
        let sample = "  Duration: 00:01:23.45, start: 0.000000, bitrate: 1500 kb/s";
        let dur = parse_ffmpeg_duration_str(sample).unwrap();
        assert!((dur - 83.45).abs() < 0.01);
    }
}
