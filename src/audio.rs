use log::{info, warn};
use serde_json::{json, Value};
use std::fs;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

const MAX_AUDIO_BYTES: usize = 10 * 1024 * 1024; // 10 MiB

#[derive(Debug, Clone)]
pub struct AudioConfig {
    pub enabled: bool,
    pub listen: String,
    pub dir: String,
    pub base_url: Option<String>,
}

impl Default for AudioConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            listen: "0.0.0.0:8088".to_string(),
            dir: "audio".to_string(),
            base_url: None,
        }
    }
}

#[derive(Debug, Clone)]
pub struct DeviceSummary {
    pub device_id: String,
    pub model: String,
    pub audio_url: Option<String>,
    pub last_seen_at: Option<u64>,
}

pub type ListDevicesFn = Arc<dyn Fn() -> Vec<DeviceSummary> + Send + Sync>;
pub type PushAudioFn = Arc<dyn Fn(&str, &str) -> Result<String, String> + Send + Sync>;

pub fn validate_clip_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 40
        && name
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_' || b == b'-')
}

pub fn clip_path(dir: &str, name: &str) -> PathBuf {
    Path::new(dir).join(format!("{name}.aac"))
}

pub fn list_clips(dir: &str) -> Vec<String> {
    let mut names = Vec::new();
    let Ok(entries) = fs::read_dir(dir) else {
        return names;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.extension().and_then(|e| e.to_str()) == Some("aac") {
            if let Some(stem) = path.file_stem().and_then(|s| s.to_str()) {
                if validate_clip_name(stem) {
                    names.push(stem.to_string());
                }
            }
        }
    }
    names.sort();
    names
}

/// Automatically download and preserve a feeder's existing cloud voice clip once
/// if it hasn't been backed up yet. Runs in a background thread so it never blocks MQTT.
pub fn backup_remote_audio_once(audio_dir: String, device_id: String, url: String) {
    if !(url.starts_with("http://") || url.starts_with("https://")) {
        return;
    }
    let safe_id: String = device_id
        .chars()
        .map(|c| {
            let lc = c.to_ascii_lowercase();
            if lc.is_ascii_lowercase() || lc.is_ascii_digit() {
                lc
            } else {
                '_'
            }
        })
        .take(32)
        .collect();
    let backup_name = format!("backup_{safe_id}");
    let out_path = clip_path(&audio_dir, &backup_name);
    if out_path.exists() {
        return;
    }

    thread::spawn(move || {
        if let Err(err) = fs::create_dir_all(&audio_dir) {
            warn!("audio backup: failed to create dir {audio_dir}: {err}");
            return;
        }
        let tmp_path = Path::new(&audio_dir).join(format!(".{backup_name}.tmp"));
        info!(
            "audio backup: saving existing voice recording for {device_id} to {}",
            out_path.display()
        );
        let status = Command::new("curl")
            .args(["-fsSL", "--max-time", "20", "-o"])
            .arg(&tmp_path)
            .arg(&url)
            .status();
        match status {
            Ok(s) if s.success() => {
                if let Ok(meta) = fs::metadata(&tmp_path) {
                    if meta.len() > 0 {
                        if let Err(err) = fs::rename(&tmp_path, &out_path) {
                            warn!("audio backup: rename failed: {err}");
                            let _ = fs::remove_file(&tmp_path);
                        } else {
                            info!(
                                "audio backup: preserved {} ({} bytes) for {device_id}",
                                out_path.display(),
                                meta.len()
                            );
                        }
                        return;
                    }
                }
                let _ = fs::remove_file(&tmp_path);
                warn!("audio backup: downloaded file was empty for {device_id}");
            }
            Ok(s) => {
                let _ = fs::remove_file(&tmp_path);
                warn!("audio backup: curl exited with {s} for {device_id}");
            }
            Err(err) => {
                let _ = fs::remove_file(&tmp_path);
                warn!("audio backup: failed to run curl: {err}");
            }
        }
    });
}

fn has_disallowed_playlist_header(bytes: &[u8]) -> bool {
    let head = &bytes[..bytes.len().min(64)];
    let s = String::from_utf8_lossy(head).trim_start().to_ascii_lowercase();
    s.starts_with("#extm3u")
        || s.starts_with("ffconcat")
        || s.starts_with("<?xml")
        || s.starts_with("<mpd")
        || s.starts_with("[playlist]")
}

pub fn save_and_transcode_audio(
    audio_dir: &str,
    name: &str,
    raw_bytes: &[u8],
) -> Result<PathBuf, String> {
    if !validate_clip_name(name) {
        return Err("name must be 1-40 lowercase letters, digits, _ or -".to_string());
    }
    if raw_bytes.is_empty() {
        return Err("empty audio upload".to_string());
    }
    if raw_bytes.len() > MAX_AUDIO_BYTES {
        return Err("audio file exceeds 10 MiB limit".to_string());
    }
    if has_disallowed_playlist_header(raw_bytes) {
        return Err("playlist files are not accepted".to_string());
    }

    fs::create_dir_all(audio_dir).map_err(|e| format!("creating {audio_dir}: {e}"))?;
    let nonce = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    let tmp_in = Path::new(audio_dir).join(format!(".upload_{name}_{nonce}.bin"));
    let tmp_out = Path::new(audio_dir).join(format!(".upload_{name}_{nonce}.aac"));
    let final_out = clip_path(audio_dir, name);

    fs::write(&tmp_in, raw_bytes).map_err(|e| format!("writing temp upload: {e}"))?;

    // Pin 44100 Hz stereo ADTS AAC (96k) to match Petlibro's native come_to_eat.aac.
    let output = Command::new("ffmpeg")
        .args(["-y", "-protocol_whitelist", "file", "-i"])
        .arg(&tmp_in)
        .args([
            "-vn",
            "-acodec",
            "aac",
            "-b:a",
            "96k",
            "-ar",
            "44100",
            "-ac",
            "2",
            "-f",
            "adts",
        ])
        .arg(&tmp_out)
        .output();

    let _ = fs::remove_file(&tmp_in);

    match output {
        Ok(out) if out.status.success() => {
            fs::rename(&tmp_out, &final_out).map_err(|e| {
                let _ = fs::remove_file(&tmp_out);
                format!("saving transcoded audio: {e}")
            })?;
            Ok(final_out)
        }
        Ok(out) => {
            let _ = fs::remove_file(&tmp_out);
            let stderr = String::from_utf8_lossy(&out.stderr);
            let tail: String = stderr.chars().rev().take(300).collect::<String>().chars().rev().collect();
            Err(format!("ffmpeg transcode failed: {tail}"))
        }
        Err(err) => {
            let _ = fs::remove_file(&tmp_out);
            Err(format!("failed to execute ffmpeg: {err}"))
        }
    }
}

pub fn start_audio_http_server(
    config: AudioConfig,
    list_devices: ListDevicesFn,
    push_audio: PushAudioFn,
) -> Result<(), Box<dyn std::error::Error>> {
    fs::create_dir_all(&config.dir)?;
    let listener = TcpListener::bind(&config.listen)?;
    info!(
        "local audio HTTP server listening on http://{} (dir={}, base_url={})",
        config.listen,
        config.dir,
        config.base_url.as_deref().unwrap_or("<unset>")
    );

    thread::spawn(move || {
        for stream in listener.incoming() {
            match stream {
                Ok(stream) => {
                    let config = config.clone();
                    let list_devices = Arc::clone(&list_devices);
                    let push_audio = Arc::clone(&push_audio);
                    thread::spawn(move || {
                        let _ = handle_connection(stream, &config, &list_devices, &push_audio);
                    });
                }
                Err(err) => {
                    warn!("audio http accept error: {err}");
                }
            }
        }
    });

    Ok(())
}

fn handle_connection(
    mut stream: TcpStream,
    config: &AudioConfig,
    list_devices: &ListDevicesFn,
    push_audio: &PushAudioFn,
) -> std::io::Result<()> {
    let _ = stream.set_read_timeout(Some(Duration::from_secs(30)));
    let _ = stream.set_write_timeout(Some(Duration::from_secs(30)));

    let mut reader = BufReader::new(stream.try_clone()?);
    let mut request_line = String::new();
    if reader.read_line(&mut request_line)? == 0 {
        return Ok(());
    }
    let parts: Vec<&str> = request_line.trim().split_whitespace().collect();
    if parts.len() < 2 {
        return send_response(&mut stream, 400, "text/plain", b"Bad Request");
    }
    let method = parts[0];
    let raw_path = parts[1].split('?').next().unwrap_or("/");

    let mut content_length: usize = 0;
    loop {
        let mut line = String::new();
        if reader.read_line(&mut line)? == 0 {
            break;
        }
        let trimmed = line.trim();
        if trimmed.is_empty() {
            break;
        }
        if let Some((k, v)) = trimmed.split_once(':') {
            if k.eq_ignore_ascii_case("content-length") {
                content_length = v.trim().parse().unwrap_or(0);
            }
        }
    }

    if content_length > MAX_AUDIO_BYTES {
        return send_response(&mut stream, 413, "text/plain", b"Payload Too Large");
    }
    let mut body = vec![0u8; content_length];
    if content_length > 0 {
        reader.read_exact(&mut body)?;
    }

    match (method, raw_path) {
        ("GET", "/") => send_response(&mut stream, 200, "text/html; charset=utf-8", INDEX_HTML.as_bytes()),
        ("GET", "/api/audio") => {
            let payload = json!({
                "clips": list_clips(&config.dir),
                "base_url": config.base_url,
            });
            send_json(&mut stream, 200, &payload)
        }
        ("GET", "/api/devices") => {
            let devices: Vec<Value> = list_devices()
                .into_iter()
                .map(|d| {
                    json!({
                        "device_id": d.device_id,
                        "model": d.model,
                        "audio_url": d.audio_url,
                        "last_seen_at": d.last_seen_at,
                    })
                })
                .collect();
            send_json(&mut stream, 200, &json!({ "devices": devices }))
        }
        ("GET", path) if path.starts_with("/audio/") && path.ends_with(".aac") => {
            let name = &path["/audio/".len()..path.len() - ".aac".len()];
            if !validate_clip_name(name) {
                return send_response(&mut stream, 400, "text/plain", b"Invalid clip name");
            }
            let file = clip_path(&config.dir, name);
            match fs::read(&file) {
                Ok(bytes) => send_response(&mut stream, 200, "audio/aac", &bytes),
                Err(_) => send_response(&mut stream, 404, "text/plain", b"Not Found"),
            }
        }
        ("POST", path) if path.starts_with("/api/audio/") => {
            let name = path["/api/audio/".len()..].trim().to_ascii_lowercase();
            match save_and_transcode_audio(&config.dir, &name, &body) {
                Ok(_) => send_json(&mut stream, 200, &json!({ "status": "ok", "name": name })),
                Err(err) => send_json(&mut stream, 400, &json!({ "error": err })),
            }
        }
        ("DELETE", path) if path.starts_with("/api/audio/") => {
            let name = path["/api/audio/".len()..].trim().to_ascii_lowercase();
            if !validate_clip_name(&name) {
                return send_json(&mut stream, 400, &json!({ "error": "invalid clip name" }));
            }
            if name.starts_with("backup_") {
                return send_json(
                    &mut stream,
                    403,
                    &json!({ "error": "backup clips are protected from deletion via API" }),
                );
            }
            let file = clip_path(&config.dir, &name);
            if file.exists() {
                let _ = fs::remove_file(file);
                send_json(&mut stream, 200, &json!({ "status": "deleted", "name": name }))
            } else {
                send_json(&mut stream, 404, &json!({ "error": "clip not found" }))
            }
        }
        ("POST", path) if path.starts_with("/api/devices/") => {
            let rest = &path["/api/devices/".len()..];
            let segs: Vec<&str> = rest.split('/').collect();
            if segs.len() == 3 && segs[1] == "audio" {
                let device_id = segs[0];
                let clip_name = segs[2].trim().to_ascii_lowercase();
                if !validate_clip_name(&clip_name) {
                    return send_json(&mut stream, 400, &json!({ "error": "invalid clip name" }));
                }
                if !clip_path(&config.dir, &clip_name).exists() {
                    return send_json(&mut stream, 404, &json!({ "error": "clip not found" }));
                }
                match push_audio(device_id, &clip_name) {
                    Ok(url) => send_json(
                        &mut stream,
                        200,
                        &json!({ "status": "pushed", "device_id": device_id, "audio_url": url }),
                    ),
                    Err(err) => send_json(&mut stream, 400, &json!({ "error": err })),
                }
            } else {
                send_response(&mut stream, 404, "text/plain", b"Not Found")
            }
        }
        _ => send_response(&mut stream, 404, "text/plain", b"Not Found"),
    }
}

fn send_json(stream: &mut TcpStream, status: u16, value: &Value) -> std::io::Result<()> {
    let body = value.to_string();
    send_response(stream, status, "application/json", body.as_bytes())
}

fn send_response(
    stream: &mut TcpStream,
    status: u16,
    content_type: &str,
    body: &[u8],
) -> std::io::Result<()> {
    let reason = match status {
        200 => "OK",
        400 => "Bad Request",
        403 => "Forbidden",
        404 => "Not Found",
        413 => "Payload Too Large",
        _ => "Error",
    };
    let header = format!(
        "HTTP/1.1 {status} {reason}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    stream.write_all(header.as_bytes())?;
    stream.write_all(body)?;
    stream.flush()
}

const INDEX_HTML: &str = r#"<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>catbro-server Voice Clips</title>
<style>
  body { font-family: system-ui, sans-serif; max-width: 720px; margin: 2rem auto; padding: 0 1rem; color: #1f2937; }
  h1, h2 { margin-bottom: .5rem; }
  .card { border: 1px solid #d1d5db; border-radius: 8px; padding: 1rem; margin: 1rem 0; }
  label { display: block; margin: .5rem 0 .25rem; font-weight: 600; }
  input, select, button { padding: .5rem; font-size: 1rem; }
  button { cursor: pointer; background: #2563eb; color: #fff; border: none; border-radius: 6px; padding: .5rem 1rem; }
  button.secondary { background: #4b5563; }
  .row { display: flex; gap: .5rem; align-items: center; flex-wrap: wrap; margin: .5rem 0; }
  #status { margin-top: .75rem; font-weight: 600; }
  code { background: #f3f4f6; padding: .15rem .35rem; border-radius: 4px; }
</style>
</head>
<body>
<h1>catbro-server Local Voice Clips</h1>
<p>Upload or record a mealtime voice message (transcoded locally to 44.1 kHz stereo ADTS AAC) and push it to any connected Petlibro feeder. Auto-saved <code>backup_*</code> clips are protected from deletion.</p>

<div class="card">
  <h2>1. Upload Voice Clip</h2>
  <label for="clipName">Clip Name (lowercase letters, digits, _ or -)</label>
  <input id="clipName" placeholder="e.g. dinner_call">
  <label for="clipFile">Audio File (.wav, .mp3, .m4a, .aac, .ogg)</label>
  <div class="row">
    <input id="clipFile" type="file" accept="audio/*">
    <button onclick="uploadClip()">Upload &amp; Transcode</button>
  </div>
</div>

<div class="card">
  <h2>2. Push Clip to Feeder</h2>
  <div class="row">
    <select id="deviceSelect"></select>
    <select id="clipSelect"></select>
    <button onclick="pushClip()">Push to Feeder</button>
    <button class="secondary" onclick="refresh()">Refresh</button>
  </div>
  <div id="clipsList"></div>
</div>

<div id="status"></div>

<script>
async function refresh() {
  const [aRes, dRes] = await Promise.all([fetch('/api/audio'), fetch('/api/devices')]);
  const a = await aRes.json();
  const d = await dRes.json();
  const ds = document.getElementById('deviceSelect');
  ds.innerHTML = (d.devices || []).map(x => `<option value="${x.device_id}">${x.device_id} (${x.model})</option>`).join('') || '<option value="">No feeders seen yet</option>';
  const cs = document.getElementById('clipSelect');
  cs.innerHTML = (a.clips || []).map(c => `<option value="${c}">${c}.aac</option>`).join('') || '<option value="">No clips yet</option>';
  document.getElementById('clipsList').innerHTML = (a.clips || []).map(c =>
    `<div class="row"><code>${c}.aac</code><audio controls src="/audio/${c}.aac"></audio></div>`
  ).join('');
}
async function uploadClip() {
  const name = document.getElementById('clipName').value.trim().toLowerCase();
  const file = document.getElementById('clipFile').files[0];
  if (!name || !file) return setStatus('Enter a clip name and choose a file.');
  setStatus('Uploading and transcoding...');
  const res = await fetch('/api/audio/' + encodeURIComponent(name), { method: 'POST', body: file });
  const data = await res.json();
  setStatus(res.ok ? 'Saved ' + data.name + '.aac' : 'Error: ' + data.error);
  refresh();
}
async function pushClip() {
  const dev = document.getElementById('deviceSelect').value;
  const clip = document.getElementById('clipSelect').value;
  if (!dev || !clip) return setStatus('Select both a feeder and a clip.');
  setStatus('Pushing ' + clip + '.aac to ' + dev + '...');
  const res = await fetch(`/api/devices/${encodeURIComponent(dev)}/audio/${encodeURIComponent(clip)}`, { method: 'POST' });
  const data = await res.json();
  setStatus(res.ok ? 'Pushed ' + data.audio_url + ' to ' + dev : 'Error: ' + data.error);
}
function setStatus(msg) { document.getElementById('status').textContent = msg; }
refresh();
</script>
</body>
</html>
"#;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn clip_name_validation() {
        assert!(validate_clip_name("dinner_call-1"));
        assert!(validate_clip_name("backup_af0123"));
        assert!(!validate_clip_name(""));
        assert!(!validate_clip_name("UPPER"));
        assert!(!validate_clip_name("../evil"));
        assert!(!validate_clip_name("a/b"));
    }

    #[test]
    fn playlist_rejection() {
        assert!(has_disallowed_playlist_header(b"#EXTM3U\nhttp://evil"));
        assert!(has_disallowed_playlist_header(b"  ffconcat version 1.0"));
        assert!(!has_disallowed_playlist_header(b"\xff\xf1\x50\x80\x00\x1f\xfc"));
    }
}
