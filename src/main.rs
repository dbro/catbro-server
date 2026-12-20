mod audio;
mod tutk_mock;

use jiff::tz::TimeZone;
use log::{debug, error, info, trace, warn};
use rumqttc::{Client, ClientError, ConnectionError, Event, MqttOptions, Packet, QoS, Transport};
use serde_json::{json, Value};
use std::collections::{BTreeSet, HashMap, HashSet};
use std::env;
use std::ffi::{CStr, CString};
use std::fs::{self, OpenOptions};
use std::io::{self, BufRead, BufReader, Write};
use std::os::raw::{c_char, c_int};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use uuid::Uuid;

unsafe extern "C" {
    fn Go2RTCStart(config_yaml: *const c_char) -> c_int;
    fn Go2RTCAddStream(name: *const c_char, source: *const c_char) -> c_int;
    fn Go2RTCLastError() -> *mut c_char;
    fn Go2RTCFreeString(s: *mut c_char);
}

/// A job for the HA publisher worker thread. We push these from the iter()
/// loops instead of calling `publish_ha_*` directly, because rumqttc's sync
/// `Client::publish` blocks on a bounded flume channel whose only consumer is
/// the event loop running in the same thread as `iter()`. Calling publish
/// more than `cap` times from inside an event handler self-deadlocks the
/// thread (see Connection::iter docs: "Don't block this while iterating").
/// The worker thread is a separate thread, so its blocking publishes are
/// drained concurrently by the iter() thread.
enum HaJob {
    PlanStates {
        device_id: String,
        slots: Vec<PlanSlot>,
    },
}

fn log_publish(result: Result<(), ClientError>, ctx: &str) {
    if let Err(err) = result {
        warn!("publish failed ({ctx}): {err}");
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Mode {
    Bridge,
    Record,
    Replay,
}

impl Mode {
    fn parse(s: &str) -> Result<Self, String> {
        match s {
            "bridge" => Ok(Mode::Bridge),
            "record" => Ok(Mode::Record),
            "replay" => Ok(Mode::Replay),
            _ => Err(format!(
                "invalid --mode {s} (expected one of: bridge, record, replay)"
            )),
        }
    }
}

/// JSONL message log. Cheap to clone (internally `Arc<Mutex<...>>`). When the
/// path is `None`, logging is a no-op. Path `"-"` writes to stdout. Every
/// MQTT message — RX from a subscribed topic or TX from a publish — goes
/// through `log`. One line per message, flushed after each write so `tail -f`
/// keeps up.
#[derive(Clone)]
struct MessageLog {
    inner: Arc<Mutex<Option<Box<dyn Write + Send>>>>,
}

impl MessageLog {
    fn new(path: Option<&str>) -> io::Result<Self> {
        let writer: Option<Box<dyn Write + Send>> = match path {
            Some("-") => Some(Box::new(io::stdout())),
            Some(p) => Some(Box::new(
                OpenOptions::new().create(true).append(true).open(p)?,
            )),
            None => None,
        };
        Ok(Self {
            inner: Arc::new(Mutex::new(writer)),
        })
    }

    fn log(&self, conn: &str, dir: &str, topic: &str, payload: &[u8]) {
        let mut guard = match self.inner.lock() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        let Some(w) = guard.as_mut() else { return };
        let entry = json!({
            "ts": now_ms(),
            "conn": conn,
            "dir": dir,
            "topic": topic,
            "payload": payload_to_json(payload),
        });
        if let Err(err) = writeln!(w, "{entry}") {
            warn!("message log write failed: {err}");
            return;
        }
        let _ = w.flush();
    }
}

fn payload_to_json(payload: &[u8]) -> Value {
    if let Ok(v) = serde_json::from_slice::<Value>(payload) {
        return v;
    }
    if let Ok(s) = std::str::from_utf8(payload) {
        return json!({ "_text": s });
    }
    let hex: String = payload.iter().map(|b| format!("{:02x}", b)).collect();
    json!({ "_hex": hex })
}

/// Thin wrapper over `rumqttc::Client` that logs every outbound publish via
/// `MessageLog` before forwarding to the underlying client. Subscriptions
/// pass through unchanged. Cheap to clone — both `Client` and `MessageLog`
/// are `Arc`-backed.
#[derive(Clone)]
struct LoggedClient {
    client: Client,
    log: MessageLog,
    conn: &'static str,
}

impl LoggedClient {
    fn new(client: Client, log: MessageLog, conn: &'static str) -> Self {
        Self { client, log, conn }
    }

    fn publish<S, V>(
        &self,
        topic: S,
        qos: QoS,
        retain: bool,
        payload: V,
    ) -> Result<(), ClientError>
    where
        S: Into<String>,
        V: Into<Vec<u8>>,
    {
        let topic = topic.into();
        let payload = payload.into();
        self.log.log(self.conn, "tx", &topic, &payload);
        self.client.publish(topic, qos, retain, payload)
    }

    fn subscribe<S: Into<String>>(&self, topic: S, qos: QoS) -> Result<(), ClientError> {
        self.client.subscribe(topic, qos)
    }
}

fn log_connection_error(broker: &str, err: &ConnectionError) {
    // Most of these are expected during reconnection — surface them at warn so a
    // tight reconnect loop is visible without burying real bugs in trace logs.
    warn!("{broker} mqtt connection error: {err}");
}

fn reconnect_backoff(_err: &ConnectionError) -> Duration {
    // rumqttc's eventloop already retries internally; we sleep briefly so a
    // pathological tight error loop (e.g. immediate refusal) doesn't pin a CPU.
    Duration::from_millis(500)
}

const PLAN_SLOTS: usize = 8;
static NEXT_PLAN_ID: AtomicU64 = AtomicU64::new(5_000_000);

fn main() -> Result<(), Box<dyn std::error::Error>> {
    env_logger::Builder::from_env(
        env_logger::Env::default().default_filter_or("petli_mock_cloud=info,rumqttc=warn"),
    )
    .format_timestamp_millis()
    .init();

    let config = parse_args(env::args().collect())?;
    if config.show_help {
        print_usage();
        return Ok(());
    }

    let log = MessageLog::new(config.log_file.as_deref())?;
    if matches!(config.mode, Mode::Bridge | Mode::Record) && config.go2rtc.enabled {
        start_go2rtc(&config.go2rtc)?;
    }

    let config = Arc::new(config);

    match config.mode {
        Mode::Bridge => run_bridge(config, log),
        Mode::Record => run_record(config, log),
        Mode::Replay => run_replay(config),
    }
}

fn run_bridge(config: Arc<Args>, log: MessageLog) -> Result<(), Box<dyn std::error::Error>> {
    info!(
        "petli bridge starting (bridge mode): petlibro={}:{} ha={}:{} bridge_prefix={} petlibro_prefixes={:?}",
        config.petlibro.host,
        config.petlibro.port,
        config.ha.host,
        config.ha.port,
        config.bridge_prefix,
        config.petlibro_topic_prefixes,
    );

    let mut pet_opts = MqttOptions::new(
        config.petlibro.client_id.clone(),
        config.petlibro.host.clone(),
        config.petlibro.port,
    );
    pet_opts.set_keep_alive(Duration::from_secs(30));
    if let Some(username) = config.petlibro.username.clone() {
        pet_opts.set_credentials(username, config.petlibro.password.clone().unwrap_or_default());
    }

    let mut ha_opts = MqttOptions::new(
        config.ha.client_id.clone(),
        config.ha.host.clone(),
        config.ha.port,
    );
    ha_opts.set_keep_alive(Duration::from_secs(30));
    if let Some(username) = config.ha.username.clone() {
        ha_opts.set_credentials(username, config.ha.password.clone().unwrap_or_default());
    }
    if config.ha_tls {
        let transport = if let Some(path) = &config.ha_ca_cert {
            let ca = fs::read(path)?;
            Transport::tls(ca, None, None)
        } else {
            Transport::tls_with_default_config()
        };
        ha_opts.set_transport(transport);
    }

    let (pet_raw, mut pet_connection) = Client::new(pet_opts, 10);
    let (ha_raw, mut ha_connection) = Client::new(ha_opts, 10);
    let pet_client = LoggedClient::new(pet_raw, log.clone(), "pet");
    let ha_client = LoggedClient::new(ha_raw, log.clone(), "ha");

    let pet_subs: Vec<String> = config
        .petlibro_topic_prefixes
        .iter()
        .map(|p| format!("{p}/+/device/+/post"))
        .collect();
    let ha_cmd_sub = format!("{}/+/command/+", config.bridge_prefix);
    let ha_plan_sub = format!("{}/+/plan/+/+/set", config.bridge_prefix);

    for pet_sub in &pet_subs {
        if let Err(err) = pet_client.subscribe(pet_sub, QoS::AtLeastOnce) {
            warn!("initial petlibro subscribe ({pet_sub}) failed (will retry on connect): {err}");
        }
    }
    if let Err(err) = ha_client.subscribe(&ha_cmd_sub, QoS::AtLeastOnce) {
        warn!("initial ha command subscribe failed (will retry on connect): {err}");
    }
    if let Err(err) = ha_client.subscribe(&ha_plan_sub, QoS::AtLeastOnce) {
        warn!("initial ha plan subscribe failed (will retry on connect): {err}");
    }

    let initial = match load_state(&config.state_file) {
        Ok(s) => {
            info!(
                "loaded state for {} devices from {}",
                s.len(),
                config.state_file
            );
            s
        }
        Err(err) => {
            warn!(
                "failed to load state from {}: {err}; starting empty",
                config.state_file
            );
            HashMap::new()
        }
    };
    let store: DeviceStore = Arc::new(Mutex::new(initial));
    let creds_path = device_creds_path(&config).to_string();
    let initial_creds = match load_device_creds_or_empty(&creds_path) {
        Ok(creds) => {
            info!("loaded {} device credential entries from {}", creds.len(), creds_path);
            creds
        }
        Err(err) => {
            warn!("failed to load device credentials from {creds_path}: {err}; starting empty");
            HashMap::new()
        }
    };
    let go2rtc_streams = if config.go2rtc.enabled {
        register_saved_go2rtc_streams(&config.go2rtc, &initial_creds)
    } else {
        HashMap::new()
    };
    let creds_store: DeviceCredStore = Arc::new(Mutex::new(initial_creds));

    let ha_client_for_pet = ha_client.clone();
    let pet_client_for_ha = pet_client.clone();

    if let Some(listen) = &config.tutk_mock_listen {
        let ip = config.tutk_mock_ip.ok_or(
            "--tutk-mock-ip <ipv4> is required when --tutk-mock-listen is set",
        )?;
        tutk_mock::spawn(listen.clone(), ip)?;
    }

    if config.audio.enabled {
        let store_for_list = Arc::clone(&store);
        let list_devices: audio::ListDevicesFn = Arc::new(move || {
            let guard = match store_for_list.lock() {
                Ok(g) => g,
                Err(p) => p.into_inner(),
            };
            let mut list: Vec<audio::DeviceSummary> = guard
                .iter()
                .map(|(id, st)| audio::DeviceSummary {
                    device_id: id.clone(),
                    model: st
                        .model
                        .clone()
                        .unwrap_or_else(|| "UNKNOWN".to_string()),
                    audio_url: st.audio_url.clone(),
                    last_seen_at: st.last_seen_at,
                })
                .collect();
            list.sort_by(|a, b| a.device_id.cmp(&b.device_id));
            list
        });

        let store_for_push = Arc::clone(&store);
        let config_for_push = Arc::clone(&config);
        let pet_for_push = pet_client.clone();
        let push_audio: audio::PushAudioFn = Arc::new(move |device_id, clip_name| {
            push_local_audio_clip(
                &pet_for_push,
                &store_for_push,
                &config_for_push,
                device_id,
                clip_name,
            )
        });

        if let Err(err) = audio::start_audio_http_server(
            config.audio.clone(),
            list_devices,
            push_audio,
        ) {
            warn!("failed to start local audio HTTP server: {err}");
        }
    }

    // See HaJob doc-comment: keep heavy publish bursts off the iter() threads.
    let (ha_job_tx, ha_job_rx) = mpsc::channel::<HaJob>();

    let ha_publisher_thread = {
        let config = Arc::clone(&config);
        let ha_client = ha_client.clone();
        thread::spawn(move || {
            while let Ok(job) = ha_job_rx.recv() {
                match job {
                    HaJob::PlanStates { device_id, slots } => {
                        log_publish(
                            publish_ha_plan_states(&ha_client, &config, &device_id, &slots),
                            "ha plan states (worker)",
                        );
                    }
                }
            }
            info!("ha publisher worker exiting");
        })
    };

    let pet_thread = {
        let config = Arc::clone(&config);
        let store = Arc::clone(&store);
        let creds_store = Arc::clone(&creds_store);
        let creds_path = creds_path.clone();
        let pet_subs = pet_subs.clone();
        let ha_job_tx = ha_job_tx.clone();
        let log_for_pet = log.clone();
        thread::spawn(move || {
            let mut discovered = HashSet::new();
            let mut discovered_attrs: HashMap<String, HashSet<String>> = HashMap::new();
            let mut go2rtc_streams = go2rtc_streams;
            for event in pet_connection.iter() {
                match event {
                    Ok(Event::Incoming(Packet::ConnAck(connack))) => {
                        info!(
                            "petlibro mqtt connected (session_present={}); resubscribing to {:?}",
                            connack.session_present, pet_subs
                        );
                        for pet_sub in &pet_subs {
                            if let Err(err) = pet_client.subscribe(pet_sub, QoS::AtLeastOnce) {
                                warn!("petlibro resubscribe ({pet_sub}) failed: {err}");
                            }
                        }
                    }
                    Ok(Event::Incoming(Packet::Publish(publish))) => {
                        log_for_pet.log("pet", "rx", &publish.topic, &publish.payload);
                        trace!(
                            "petlibro <- topic={} bytes={}",
                            publish.topic,
                            publish.payload.len()
                        );
                        let parsed = serde_json::from_slice::<Value>(&publish.payload).ok();
                        let is_response = parsed
                            .as_ref()
                            .and_then(|v| v.get("code").cloned())
                            .is_some();
                        let rx_cmd = parsed
                            .as_ref()
                            .and_then(|v| v.get("cmd").and_then(|x| x.as_str()))
                            .map(str::to_string);
                        if let Some(info) = extract_topic_info(&publish.topic) {
                            let device_id = info.device_id;
                            let base = info.base;
                            let model = info.model;
                            let seeded = ensure_device_with_topic(
                                &store,
                                &device_id,
                                Some(&info.topic_prefix),
                                Some(&model),
                                now_ms(),
                            );
                            if seeded {
                                info!(
                                    "seeded plan store for new device {device_id} (model={model}, prefix={})",
                                    info.topic_prefix
                                );
                                persist_state(&store, Some(&config.state_file));
                            }

                            if let Some(uid) = parse_device_start_uid(parsed.as_ref()) {
                                handle_discovered_uid(
                                    &config,
                                    &creds_store,
                                    &creds_path,
                                    &mut go2rtc_streams,
                                    &device_id,
                                    &uid,
                                );
                            }

                            // Cloud-style session handshake: on DEVICE_START_EVENT or
                            // ATTR_PUSH_EVENT, push DEVICE_CONFIG_SYNC + FEEDING_PLAN_SERVICE
                            // unless we've already done so within the debounce window.
                            if matches!(
                                rx_cmd.as_deref(),
                                Some("DEVICE_START_EVENT") | Some("ATTR_PUSH_EVENT")
                            ) {
                                let pushes =
                                    maybe_handshake(&store, &device_id, &config, now_ms());
                                if !pushes.is_empty() {
                                    info!(
                                        "session handshake for {device_id}: pushing CONFIG_SYNC + FEEDING_PLAN_SERVICE"
                                    );
                                    for (topic, payload) in pushes {
                                        log_publish(
                                            pet_client.publish(
                                                topic,
                                                QoS::AtLeastOnce,
                                                false,
                                                payload,
                                            ),
                                            "session handshake push",
                                        );
                                    }
                                    persist_state(&store, Some(&config.state_file));
                                }
                            }
                            if publish.topic.contains("/event/") {
                                log_publish(
                                    publish_ha_event(
                                        &ha_client_for_pet,
                                        &config,
                                        &device_id,
                                        &publish.payload,
                                    ),
                                    "ha event forward",
                                );
                                if record_feeding_if_completed(
                                    &store,
                                    &device_id,
                                    &publish.payload,
                                    &config.timezone,
                                ) {
                                    persist_state(&store, Some(&config.state_file));
                                    publish_ha_feeding_stats(
                                        &ha_client_for_pet,
                                        &config,
                                        &store,
                                        &device_id,
                                    );
                                }
                            }
                            if let Some(ntp_payload) = build_ntp_sync_if_needed(
                                &config,
                                &base,
                                &publish.payload,
                                now_ms(),
                            ) {
                                debug!("sending NTP_SYNC to {device_id}");
                                log_publish(
                                    pet_client.publish(
                                        ntp_payload.0,
                                        QoS::AtLeastOnce,
                                        false,
                                        ntp_payload.1,
                                    ),
                                    "ntp sync",
                                );
                            }
                            let entry = discovered_attrs
                                .entry(device_id.clone())
                                .or_insert_with(default_attr_keys);
                            if let Some(attr_map) = parse_attr_push_event(&publish.payload) {
                                // Capture settings & preserve/backup existing voice recording URL.
                                if let Some(new_remote_audio) =
                                    update_device_settings_from_attrs(&store, &device_id, &attr_map)
                                {
                                    persist_state(&store, Some(&config.state_file));
                                    let is_local = config
                                        .audio
                                        .base_url
                                        .as_deref()
                                        .map(|b| new_remote_audio.starts_with(b.trim_end_matches('/')))
                                        .unwrap_or(false);
                                    if !is_local {
                                        audio::backup_remote_audio_once(
                                            config.audio.dir.clone(),
                                            device_id.clone(),
                                            new_remote_audio,
                                        );
                                    }
                                }

                                let mut newly_added = false;
                                for key in attr_map.keys() {
                                    if attr_allowed(key) && entry.insert(key.to_string()) {
                                        newly_added = true;
                                    }
                                }
                                if discovered.insert(device_id.clone()) || newly_added {
                                    info!(
                                        "publishing HA discovery for {device_id} (model={model}, {} attrs)",
                                        entry.len()
                                    );
                                    log_publish(
                                        publish_ha_device_discovery(
                                            &ha_client_for_pet,
                                            &config,
                                            &device_id,
                                            &model,
                                            entry,
                                        ),
                                        "ha discovery",
                                    );
                                    publish_ha_control_states(
                                        &ha_client_for_pet,
                                        &config,
                                        &store,
                                        &device_id,
                                    );
                                }
                                log_publish(
                                    publish_ha_attribute_states(
                                        &ha_client_for_pet,
                                        &config,
                                        &device_id,
                                        &attr_map,
                                    ),
                                    "ha attr states",
                                );
                                publish_ha_control_states(
                                    &ha_client_for_pet,
                                    &config,
                                    &store,
                                    &device_id,
                                );
                            } else if !is_response && discovered.insert(device_id.clone()) {
                                info!("publishing HA discovery for {device_id} (model={model})");
                                log_publish(
                                    publish_ha_device_discovery(
                                        &ha_client_for_pet,
                                        &config,
                                        &device_id,
                                        &model,
                                        entry,
                                    ),
                                    "ha discovery",
                                );
                                publish_ha_control_states(
                                    &ha_client_for_pet,
                                    &config,
                                    &store,
                                    &device_id,
                                );
                            }

                            if seeded {
                                let slots = store
                                    .lock()
                                    .unwrap()
                                    .get(&device_id)
                                    .map(|d| d.plans.clone())
                                    .unwrap_or_default();
                                if let Err(err) = ha_job_tx.send(HaJob::PlanStates {
                                    device_id: device_id.clone(),
                                    slots,
                                }) {
                                    warn!("ha publisher channel closed: {err}");
                                }
                            }

                            if let Some((resp_topic, resp_payload)) = build_response(
                                &publish.topic,
                                &publish.payload,
                                &base,
                                &device_id,
                                &store,
                                &config,
                                now_ms(),
                            ) {
                                debug!("petlibro -> topic={resp_topic}");
                                log_publish(
                                    pet_client.publish(
                                        resp_topic,
                                        QoS::AtLeastOnce,
                                        false,
                                        resp_payload,
                                    ),
                                    "device response",
                                );
                            }
                        } else {
                            debug!(
                                "petlibro publish on unparseable topic {}",
                                publish.topic
                            );
                        }
                    }
                    Ok(_) => {}
                    Err(err) => {
                        log_connection_error("petlibro", &err);
                        thread::sleep(reconnect_backoff(&err));
                    }
                }
            }
            warn!("petlibro event loop exited");
        })
    };

    let ha_thread = {
        let config = Arc::clone(&config);
        let store = Arc::clone(&store);
        let ha_cmd_sub = ha_cmd_sub.clone();
        let ha_plan_sub = ha_plan_sub.clone();
        let ha_client_for_ha = ha_client.clone();
        let ha_job_tx = ha_job_tx.clone();
        let log_for_ha = log.clone();
        thread::spawn(move || {
            for event in ha_connection.iter() {
                match event {
                    Ok(Event::Incoming(Packet::ConnAck(connack))) => {
                        info!(
                            "homeassistant mqtt connected (session_present={}); resubscribing",
                            connack.session_present
                        );
                        if let Err(err) =
                            ha_client_for_ha.subscribe(&ha_cmd_sub, QoS::AtLeastOnce)
                        {
                            warn!("ha command resubscribe failed: {err}");
                        }
                        if let Err(err) =
                            ha_client_for_ha.subscribe(&ha_plan_sub, QoS::AtLeastOnce)
                        {
                            warn!("ha plan resubscribe failed: {err}");
                        }
                    }
                    Ok(Event::Incoming(Packet::Publish(publish))) => {
                        log_for_ha.log("ha", "rx", &publish.topic, &publish.payload);
                        trace!(
                            "homeassistant <- topic={} bytes={}",
                            publish.topic,
                            publish.payload.len()
                        );
                        if let Some((device_id, command)) =
                            parse_ha_command_topic(&config, &publish.topic)
                        {
                            let payload_str = std::str::from_utf8(&publish.payload)
                                .unwrap_or("")
                                .trim();
                            match command.as_str() {
                                "feed" => {
                                    let portions = payload_str
                                        .parse::<u32>()
                                        .ok()
                                        .filter(|&p| (1..=12).contains(&p))
                                        .unwrap_or_else(|| {
                                            let guard = store.lock().unwrap();
                                            guard
                                                .get(&device_id)
                                                .map(|s| s.manual_feed_portions.clamp(1, 12))
                                                .unwrap_or(1)
                                        });
                                    info!("manual feed requested for {device_id} ({portions} portion(s))");
                                    let prefix = device_topic_prefix(&store, &config, &device_id);
                                    let topic = format!("{prefix}/{device_id}/device/service/sub");
                                    let payload = manual_feed_payload(&device_id, portions);
                                    log_publish(
                                        pet_client_for_ha.publish(
                                            topic,
                                            QoS::AtLeastOnce,
                                            false,
                                            payload,
                                        ),
                                        "manual feed",
                                    );
                                }
                                "manual_feed_portions" => {
                                    if let Ok(p) = payload_str.parse::<u32>() {
                                        let clamped = p.clamp(1, 12);
                                        ensure_device(&store, &device_id);
                                        if let Ok(mut guard) = store.lock() {
                                            if let Some(st) = guard.get_mut(&device_id) {
                                                st.manual_feed_portions = clamped;
                                            }
                                        }
                                        persist_state(&store, Some(&config.state_file));
                                        publish_ha_control_states(
                                            &ha_client_for_ha,
                                            &config,
                                            &store,
                                            &device_id,
                                        );
                                    }
                                }
                                "light" => {
                                    let on = matches!(payload_str, "ON" | "on" | "true" | "1");
                                    info!("setting lightSwitch={on} for {device_id}");
                                    log_publish(
                                        publish_granary_settings_update(
                                            &pet_client_for_ha,
                                            &store,
                                            &config,
                                            &device_id,
                                            GranarySettingOverride::Light(on),
                                        ),
                                        "light switch",
                                    );
                                    persist_state(&store, Some(&config.state_file));
                                    publish_ha_control_states(
                                        &ha_client_for_ha,
                                        &config,
                                        &store,
                                        &device_id,
                                    );
                                }
                                "buttons_lock" => {
                                    let on = matches!(payload_str, "ON" | "on" | "true" | "1");
                                    info!("setting disableHardwareButton={on} for {device_id}");
                                    log_publish(
                                        publish_granary_settings_update(
                                            &pet_client_for_ha,
                                            &store,
                                            &config,
                                            &device_id,
                                            GranarySettingOverride::ButtonsLock(on),
                                        ),
                                        "buttons lock",
                                    );
                                    persist_state(&store, Some(&config.state_file));
                                    publish_ha_control_states(
                                        &ha_client_for_ha,
                                        &config,
                                        &store,
                                        &device_id,
                                    );
                                }
                                "volume" => {
                                    if let Ok(v) = payload_str.parse::<u32>() {
                                        let vol = v.min(100);
                                        info!("setting volume={vol} for {device_id}");
                                        log_publish(
                                            publish_granary_settings_update(
                                                &pet_client_for_ha,
                                                &store,
                                                &config,
                                                &device_id,
                                                GranarySettingOverride::Volume(vol),
                                            ),
                                            "volume",
                                        );
                                        persist_state(&store, Some(&config.state_file));
                                        publish_ha_control_states(
                                            &ha_client_for_ha,
                                            &config,
                                            &store,
                                            &device_id,
                                        );
                                    }
                                }
                                "push_audio" => {
                                    let clip = payload_str.to_ascii_lowercase();
                                    if !clip.is_empty() {
                                        match push_local_audio_clip(
                                            &pet_client_for_ha,
                                            &store,
                                            &config,
                                            &device_id,
                                            &clip,
                                        ) {
                                            Ok(url) => info!("pushed audio {url} to {device_id}"),
                                            Err(err) => warn!("push_audio failed for {device_id}: {err}"),
                                        }
                                    }
                                }
                                _ => {
                                    debug!("unknown HA command: {command}");
                                }
                            }
                        } else if let Some((device_id, slot_idx, field)) =
                            parse_ha_plan_topic(&config, &publish.topic)
                        {
                            ensure_device(&store, &device_id);
                            let value = match std::str::from_utf8(&publish.payload) {
                                Ok(s) => s.to_string(),
                                Err(err) => {
                                    warn!(
                                        "non-utf8 payload on plan topic {}: {err}",
                                        publish.topic
                                    );
                                    continue;
                                }
                            };
                            debug!(
                                "ha plan update: device={device_id} slot={slot_idx} field={field} value={value}"
                            );
                            let updated_slots = {
                                let mut guard = match store.lock() {
                                    Ok(g) => g,
                                    Err(err) => {
                                        error!("plan store mutex poisoned: {err}");
                                        continue;
                                    }
                                };
                                let state = guard
                                    .get_mut(&device_id)
                                    .expect("device seeded above");
                                let changed = {
                                    let slot = &mut state.plans[slot_idx - 1];
                                    let c = apply_plan_update(slot, &field, &value);
                                    if c {
                                        if slot.enabled && slot.plan_id.is_none() {
                                            slot.plan_id = Some(
                                                NEXT_PLAN_ID
                                                    .fetch_add(1, Ordering::Relaxed),
                                            );
                                        } else if !slot.enabled {
                                            slot.plan_id = None;
                                        }
                                        slot.sync_time = now_ms();
                                    }
                                    c
                                };
                                if changed {
                                    Some(state.plans.clone())
                                } else {
                                    None
                                }
                            };
                            if let Some(slots) = updated_slots {
                                info!(
                                    "plan updated for {device_id}: pushing {} active plans",
                                    active_plans(&slots).len()
                                );
                                persist_state(&store, Some(&config.state_file));
                                log_publish(
                                    publish_feeding_plan_to_device(
                                        &pet_client_for_ha,
                                        &store,
                                        &config,
                                        &device_id,
                                        &slots,
                                    ),
                                    "feeding plan to device",
                                );
                                if let Err(err) = ha_job_tx.send(HaJob::PlanStates {
                                    device_id: device_id.clone(),
                                    slots,
                                }) {
                                    warn!("ha publisher channel closed: {err}");
                                }
                            } else {
                                trace!(
                                    "ha plan update was a no-op for {device_id} slot {slot_idx} field {field}"
                                );
                            }
                        } else {
                            debug!("ha publish on unhandled topic {}", publish.topic);
                        }
                    }
                    Ok(_) => {}
                    Err(err) => {
                        log_connection_error("homeassistant", &err);
                        thread::sleep(reconnect_backoff(&err));
                    }
                }
            }
            warn!("homeassistant event loop exited");
        })
    };

    // Drop the main-held sender so the worker exits once both iter threads
    // (which hold their own clones) finish.
    drop(ha_job_tx);

    let _ = pet_thread.join();
    let _ = ha_thread.join();
    let _ = ha_publisher_thread.join();

    Ok(())
}

fn run_record(config: Arc<Args>, log: MessageLog) -> Result<(), Box<dyn std::error::Error>> {
    let creds_path = device_creds_path(&config).to_string();
    let device_creds = load_device_creds(&creds_path)?;
    let go2rtc_streams = if config.go2rtc.enabled {
        register_saved_go2rtc_streams(&config.go2rtc, &device_creds)
    } else {
        HashMap::new()
    };
    let creds_store: DeviceCredStore = Arc::new(Mutex::new(device_creds.clone()));
    info!(
        "petli bridge starting (record mode): local={}:{} cloud={}:{} devices={} petlibro_prefixes={:?}",
        config.petlibro.host,
        config.petlibro.port,
        config.cloud.host,
        config.cloud.port,
        cloud_ready_device_count(&device_creds),
        config.petlibro_topic_prefixes,
    );

    let mut pet_opts = MqttOptions::new(
        config.petlibro.client_id.clone(),
        config.petlibro.host.clone(),
        config.petlibro.port,
    );
    pet_opts.set_keep_alive(Duration::from_secs(30));
    if let Some(username) = config.petlibro.username.clone() {
        pet_opts.set_credentials(username, config.petlibro.password.clone().unwrap_or_default());
    }

    let (pet_raw, mut pet_connection) = Client::new(pet_opts, 10);
    let pet_client = LoggedClient::new(pet_raw, log.clone(), "pet");

    let pet_subs: Vec<String> = config
        .petlibro_topic_prefixes
        .iter()
        .map(|p| format!("{p}/+/device/+/post"))
        .collect();
    for pet_sub in &pet_subs {
        if let Err(err) = pet_client.subscribe(pet_sub, QoS::AtLeastOnce) {
            warn!("initial petlibro subscribe ({pet_sub}) failed (will retry on connect): {err}");
        }
    }

    // One cloud connection per device. The pet thread routes each device's
    // posts to its own relay; each relay independently subscribes to that
    // device's `/sub` topics and forwards them back to the local broker.
    let mut cloud_clients: HashMap<String, LoggedClient> = HashMap::new();
    let mut cloud_threads: Vec<thread::JoinHandle<()>> = Vec::new();

    for (device_id, creds) in device_creds.iter() {
        let Some((client_id, username, password)) = cloud_mqtt_creds(device_id, creds) else {
            debug!("no complete cloud MQTT creds for {device_id}; skipping cloud relay");
            continue;
        };
        let mut cloud_opts =
            MqttOptions::new(client_id, config.cloud.host.clone(), config.cloud.port);
        cloud_opts.set_keep_alive(Duration::from_secs(30));
        cloud_opts.set_credentials(username, password);
        if config.cloud_tls {
            let transport = if let Some(path) = &config.cloud_ca_cert {
                let ca = fs::read(path)?;
                Transport::tls(ca, None, None)
            } else {
                Transport::tls_with_default_config()
            };
            cloud_opts.set_transport(transport);
        }

        let (cloud_raw, mut cloud_connection) = Client::new(cloud_opts, 10);
        let cloud_client = LoggedClient::new(cloud_raw, log.clone(), "cloud");
        let cloud_subs: Vec<String> = config
            .petlibro_topic_prefixes
            .iter()
            .map(|p| format!("{p}/{device_id}/device/+/sub"))
            .collect();
        for cloud_sub in &cloud_subs {
            if let Err(err) = cloud_client.subscribe(cloud_sub, QoS::AtLeastOnce) {
                warn!("initial cloud subscribe ({cloud_sub}) failed for {device_id}: {err}");
            }
        }
        cloud_clients.insert(device_id.clone(), cloud_client.clone());

        let thread_pet_client = pet_client.clone();
        let thread_log = log.clone();
        let thread_device_id = device_id.clone();
        let thread_cloud_client = cloud_client.clone();
        let thread_cloud_subs = cloud_subs;
        let handle = thread::spawn(move || {
            for event in cloud_connection.iter() {
                match event {
                    Ok(Event::Incoming(Packet::ConnAck(connack))) => {
                        info!(
                            "cloud[{thread_device_id}] connected (session_present={})",
                            connack.session_present
                        );
                        for thread_cloud_sub in &thread_cloud_subs {
                            if let Err(err) =
                                thread_cloud_client.subscribe(thread_cloud_sub, QoS::AtLeastOnce)
                            {
                                warn!("cloud[{thread_device_id}] resubscribe ({thread_cloud_sub}) failed: {err}");
                            }
                        }
                    }
                    Ok(Event::Incoming(Packet::Publish(publish))) => {
                        thread_log.log("cloud", "rx", &publish.topic, &publish.payload);
                        log_publish(
                            thread_pet_client.publish(
                                publish.topic.clone(),
                                QoS::AtLeastOnce,
                                false,
                                publish.payload.to_vec(),
                            ),
                            "relay cloud->device",
                        );
                    }
                    Ok(_) => {}
                    Err(err) => {
                        log_connection_error(&format!("cloud[{thread_device_id}]"), &err);
                        thread::sleep(reconnect_backoff(&err));
                    }
                }
            }
            warn!("cloud[{thread_device_id}] event loop exited");
        });
        cloud_threads.push(handle);
    }

    let cloud_clients = Arc::new(cloud_clients);
    if cloud_clients.is_empty() {
        return Err(format!("{creds_path} contains no complete cloud credential entries").into());
    }

    let pet_thread = {
        let cloud_clients = Arc::clone(&cloud_clients);
        let pet_client = pet_client.clone();
        let pet_subs = pet_subs.clone();
        let config = Arc::clone(&config);
        let creds_store = Arc::clone(&creds_store);
        let creds_path = creds_path.clone();
        let log = log.clone();
        thread::spawn(move || {
            let mut warned_unknown: HashSet<String> = HashSet::new();
            let mut go2rtc_streams = go2rtc_streams;
            for event in pet_connection.iter() {
                match event {
                    Ok(Event::Incoming(Packet::ConnAck(connack))) => {
                        info!(
                            "petlibro mqtt connected (session_present={}); resubscribing to {:?}",
                            connack.session_present, pet_subs
                        );
                        for pet_sub in &pet_subs {
                            if let Err(err) = pet_client.subscribe(pet_sub, QoS::AtLeastOnce) {
                                warn!("petlibro resubscribe ({pet_sub}) failed: {err}");
                            }
                        }
                    }
                    Ok(Event::Incoming(Packet::Publish(publish))) => {
                        log.log("pet", "rx", &publish.topic, &publish.payload);
                        let Some((device_id, _)) = extract_device_id_and_base(&publish.topic)
                        else {
                            debug!("pet rx on unparseable topic {}", publish.topic);
                            continue;
                        };
                        let parsed = serde_json::from_slice::<Value>(&publish.payload).ok();
                        if let Some(uid) = parse_device_start_uid(parsed.as_ref()) {
                            handle_discovered_uid(
                                &config,
                                &creds_store,
                                &creds_path,
                                &mut go2rtc_streams,
                                &device_id,
                                &uid,
                            );
                        }
                        let Some(cloud) = cloud_clients.get(&device_id) else {
                            if warned_unknown.insert(device_id.clone()) {
                                warn!(
                                    "no cloud creds for device {device_id}; logging only, not forwarding"
                                );
                            }
                            continue;
                        };
                        log_publish(
                            cloud.publish(
                                publish.topic.clone(),
                                QoS::AtLeastOnce,
                                false,
                                publish.payload.to_vec(),
                            ),
                            "relay device->cloud",
                        );
                    }
                    Ok(_) => {}
                    Err(err) => {
                        log_connection_error("petlibro", &err);
                        thread::sleep(reconnect_backoff(&err));
                    }
                }
            }
            warn!("petlibro event loop exited");
        })
    };

    let _ = pet_thread.join();
    for handle in cloud_threads {
        let _ = handle.join();
    }

    Ok(())
}

#[derive(Clone, Debug)]
struct LogEntry {
    ts: u64,
    conn: String,
    dir: String,
    topic: String,
    payload: Value,
}

fn read_log(path: &str) -> Result<Vec<LogEntry>, Box<dyn std::error::Error>> {
    let file = fs::File::open(path)?;
    let reader = BufReader::new(file);
    let mut entries = Vec::new();
    for (i, line) in reader.lines().enumerate() {
        let line = line?;
        if line.trim().is_empty() {
            continue;
        }
        let v: Value = match serde_json::from_str(&line) {
            Ok(v) => v,
            Err(err) => {
                warn!("replay log line {}: invalid JSON: {err}", i + 1);
                continue;
            }
        };
        let ts = v.get("ts").and_then(|x| x.as_u64()).unwrap_or(0);
        let conn = v
            .get("conn")
            .and_then(|x| x.as_str())
            .unwrap_or("")
            .to_string();
        let dir = v
            .get("dir")
            .and_then(|x| x.as_str())
            .unwrap_or("")
            .to_string();
        let topic = v
            .get("topic")
            .and_then(|x| x.as_str())
            .unwrap_or("")
            .to_string();
        let payload = v.get("payload").cloned().unwrap_or(Value::Null);
        entries.push(LogEntry { ts, conn, dir, topic, payload });
    }
    Ok(entries)
}

/// Treat both bridge-mode (`pet tx` = synthesised by us) and record-mode
/// (`pet tx` = forwarded from real cloud) the same way: every `pet tx` is the
/// expected response for some preceding `pet rx`, indexed by msgId.
fn run_replay(config: Arc<Args>) -> Result<(), Box<dyn std::error::Error>> {
    let path = config
        .replay_file
        .as_deref()
        .ok_or("--replay-file is required for replay mode")?;
    info!("replay: loading {path}");
    let entries = read_log(path)?;
    info!("replay: loaded {} entries", entries.len());

    let ignore: HashSet<String> = config.ignore_fields.iter().cloned().collect();
    let store: DeviceStore = Arc::new(Mutex::new(HashMap::new()));

    // All pet-tx entries are candidate "expected responses". Index by msgId
    // where available; fall back to topic+time matching for replies without one.
    let mut expected_by_msg_id: HashMap<String, Vec<usize>> = HashMap::new();
    let mut all_tx_indices: Vec<usize> = Vec::new();
    for (i, e) in entries.iter().enumerate() {
        if e.conn == "pet" && e.dir == "tx" {
            all_tx_indices.push(i);
            if let Some(msg_id) = e.payload.get("msgId").and_then(|x| x.as_str()) {
                if !msg_id.is_empty() {
                    expected_by_msg_id
                        .entry(msg_id.to_string())
                        .or_default()
                        .push(i);
                }
            }
        }
    }

    let mut total = 0usize;
    let mut matched = 0usize;
    let mut diverged = 0usize;
    let mut unmatched_synth = 0usize;
    let mut matched_indices: HashSet<usize> = HashSet::new();

    for e in &entries {
        // Plan-state tracking: cloud pushes carry the device's full plan data.
        // Apply them to `store` so subsequent device GET_FEEDING_PLAN_EVENT
        // / FEEDING_PLAN_SERVICE rx synth from the right plans.
        if e.conn == "pet" && e.dir == "tx" {
            if let Some(plans) = e.payload.get("plans").and_then(|x| x.as_array()) {
                // The device's own acks send back a shortened {planId, syncTime}
                // form; only cloud pushes carry executionTime. Skip the acks.
                if plans.iter().any(|p| p.get("executionTime").is_some()) {
                    if let Some((device_id, _)) = extract_device_id_and_base(&e.topic) {
                        seed_plans_from_cloud_push(&store, &device_id, plans);
                    }
                }
            }
            continue;
        }
        if !(e.conn == "pet" && e.dir == "rx") {
            continue;
        }
        let Some((device_id, base)) = extract_device_id_and_base(&e.topic) else {
            continue;
        };
        ensure_device(&store, &device_id);
        let payload_bytes = serde_json::to_vec(&e.payload).unwrap_or_default();

        let virtual_now = e.ts;
        let mut synths: Vec<(String, Vec<u8>)> = Vec::new();
        if let Some(p) = build_response(
            &e.topic,
            &payload_bytes,
            &base,
            &device_id,
            &store,
            &config,
            virtual_now,
        ) {
            synths.push(p);
        }
        if let Some(p) = build_ntp_sync_if_needed(
            &config,
            &base,
            &payload_bytes,
            virtual_now,
        ) {
            synths.push(p);
        }
        // Cloud-style session handshake — same trigger as bridge mode.
        let rx_cmd = e.payload.get("cmd").and_then(|x| x.as_str());
        if matches!(rx_cmd, Some("DEVICE_START_EVENT") | Some("ATTR_PUSH_EVENT")) {
            for p in maybe_handshake(&store, &device_id, &config, virtual_now) {
                synths.push(p);
            }
        }

        for (synth_topic, synth_payload) in synths {
            total += 1;
            let synth_json: Value = serde_json::from_slice(&synth_payload).unwrap_or(Value::Null);
            let synth_msg_id = synth_json
                .get("msgId")
                .and_then(|x| x.as_str())
                .filter(|s| !s.is_empty())
                .map(str::to_string);
            let synth_cmd = synth_json.get("cmd").and_then(|x| x.as_str());

            // Try msgId-indexed match first. UUIDv4 msgIds we generate will
            // never collide with the cloud's, so fall through to topic+ts
            // matching when the msgId lookup is empty.
            let by_msg_id: Vec<usize> = synth_msg_id
                .as_ref()
                .and_then(|id| expected_by_msg_id.get(id).cloned())
                .unwrap_or_default()
                .into_iter()
                .filter(|i| !matched_indices.contains(i))
                .collect();
            let candidate_idxs: Vec<usize> = if !by_msg_id.is_empty() {
                by_msg_id
            } else {
                all_tx_indices
                    .iter()
                    .copied()
                    .filter(|i| !matched_indices.contains(i))
                    .filter(|i| {
                        let x = &entries[*i];
                        x.topic == synth_topic
                            && x.ts.saturating_sub(e.ts) <= 5000
                            && x.ts >= e.ts.saturating_sub(50)
                    })
                    .collect()
            };

            // Prefer candidates whose payload cmd matches the synth's cmd —
            // disambiguates msgId collisions and the NTP / NTP_SYNC topic clash.
            let narrowed_idxs: Vec<usize> = if let Some(cmd) = synth_cmd {
                let m: Vec<usize> = candidate_idxs
                    .iter()
                    .copied()
                    .filter(|i| {
                        entries[*i].payload.get("cmd").and_then(|x| x.as_str()) == Some(cmd)
                    })
                    .collect();
                if m.is_empty() {
                    candidate_idxs
                } else {
                    m
                }
            } else {
                candidate_idxs
            };

            let chosen_idx = narrowed_idxs
                .into_iter()
                .min_by_key(|i| (entries[*i].ts as i64 - e.ts as i64).abs());

            match chosen_idx {
                Some(idx) => {
                    let rec = &entries[idx];
                    if rec.topic != synth_topic {
                        diverged += 1;
                        println!(
                            "DIVERGE topic msgId={:?} synth_topic={} recorded_topic={}",
                            synth_msg_id, synth_topic, rec.topic
                        );
                        continue;
                    }
                    match compare_json(&synth_json, &rec.payload, &ignore) {
                        Ok(()) => {
                            matched += 1;
                            matched_indices.insert(idx);
                        }
                        Err(diff) => {
                            diverged += 1;
                            matched_indices.insert(idx);
                            println!(
                                "DIVERGE msgId={:?} topic={}\n  where: {}\n  synth:    {}\n  recorded: {}",
                                synth_msg_id, synth_topic, diff, synth_json, rec.payload
                            );
                        }
                    }
                }
                None => {
                    unmatched_synth += 1;
                    println!(
                        "UNMATCHED_SYNTH msgId={:?} topic={} synth={}",
                        synth_msg_id, synth_topic, synth_json
                    );
                }
            }
        }
    }

    let mut unmatched_recording = 0usize;
    for i in &all_tx_indices {
        if matched_indices.contains(i) {
            continue;
        }
        let rec = &entries[*i];
        let cmd = rec
            .payload
            .get("cmd")
            .and_then(|x| x.as_str())
            .unwrap_or("?");
        let msg_id = rec
            .payload
            .get("msgId")
            .and_then(|x| x.as_str())
            .unwrap_or("");
        unmatched_recording += 1;
        println!(
            "UNMATCHED_RECORD msgId={} cmd={} topic={}",
            msg_id, cmd, rec.topic
        );
    }

    println!("\n=== replay summary ===");
    println!("synthesised:         {total}");
    println!("matched:             {matched}");
    println!("diverged:            {diverged}");
    println!("unmatched synth:     {unmatched_synth}");
    println!("unmatched recording: {unmatched_recording}");

    Ok(())
}

fn compare_json(synth: &Value, recorded: &Value, ignore: &HashSet<String>) -> Result<(), String> {
    match (synth, recorded) {
        (Value::Object(am), Value::Object(bm)) => {
            let a_keys: BTreeSet<&str> = am
                .keys()
                .map(|s| s.as_str())
                .filter(|k| !ignore.contains(*k))
                .collect();
            let b_keys: BTreeSet<&str> = bm
                .keys()
                .map(|s| s.as_str())
                .filter(|k| !ignore.contains(*k))
                .collect();
            if a_keys != b_keys {
                let only_a: Vec<&&str> = a_keys.difference(&b_keys).collect();
                let only_b: Vec<&&str> = b_keys.difference(&a_keys).collect();
                return Err(format!(
                    ": keys synth_only={:?} recorded_only={:?}",
                    only_a, only_b
                ));
            }
            for k in &a_keys {
                if let Err(e) = compare_json(&am[*k], &bm[*k], ignore) {
                    return Err(format!(".{}{}", k, e));
                }
            }
            Ok(())
        }
        (Value::Array(av), Value::Array(bv)) => {
            if av.len() != bv.len() {
                return Err(format!(": length synth={} recorded={}", av.len(), bv.len()));
            }
            for (i, (x, y)) in av.iter().zip(bv.iter()).enumerate() {
                if let Err(e) = compare_json(x, y, ignore) {
                    return Err(format!("[{}]{}", i, e));
                }
            }
            Ok(())
        }
        (x, y) if x == y => Ok(()),
        (x, y) => Err(format!(": synth={} recorded={}", x, y)),
    }
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
struct PlanSlot {
    #[serde(skip_serializing_if = "Option::is_none", default)]
    plan_id: Option<u64>,
    enabled: bool,
    execution_time: String,
    grain_num: u32,
    repeat_day: BTreeSet<u8>,
    enable_audio: bool,
    audio_times: u32,
    sync_time: u64,
}

impl PlanSlot {
    fn empty() -> Self {
        Self {
            plan_id: None,
            enabled: false,
            execution_time: "08:00".to_string(),
            grain_num: 1,
            repeat_day: (1..=7).collect(),
            enable_audio: true,
            audio_times: 2,
            sync_time: 0,
        }
    }

    fn to_wire(&self) -> Value {
        let mut days: Vec<u8> = Vec::with_capacity(7);
        if self.repeat_day.contains(&7) {
            days.push(7);
        }
        for d in 1..=6u8 {
            if self.repeat_day.contains(&d) {
                days.push(d);
            }
        }
        while days.len() < 7 {
            days.push(0);
        }
        json!({
            "planId": self.plan_id.unwrap_or(0),
            "executionTime": self.execution_time,
            "repeatDay": days,
            "enableAudio": self.enable_audio,
            "audioTimes": self.audio_times,
            "grainNum": self.grain_num,
            "syncTime": self.sync_time,
        })
    }
}

fn default_manual_feed_portions() -> u32 {
    1
}

#[derive(Clone, Debug, Default, serde::Serialize, serde::Deserialize)]
struct DeviceState {
    #[serde(skip_serializing_if = "Option::is_none", default)]
    model: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    topic_prefix: Option<String>,
    #[serde(default = "default_manual_feed_portions")]
    manual_feed_portions: u32,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    audio_url: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    volume: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    enable_audio: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    light_switch: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    light_aging_type: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    disable_hardware_button: Option<bool>,
    #[serde(default)]
    plans: Vec<PlanSlot>,
    /// ms epoch of the last config+plan push the bridge sent to this device.
    /// Used to debounce repeat handshakes within `--handshake-debounce-ms`.
    #[serde(skip_serializing_if = "Option::is_none", default)]
    last_handshake_at: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    last_seen_at: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    today_date: Option<String>,
    #[serde(default)]
    today_feedings: u32,
    #[serde(default)]
    today_portions: u32,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    last_feed_time: Option<String>,
}

fn load_state(path: &str) -> Result<HashMap<String, DeviceState>, Box<dyn std::error::Error>> {
    match fs::read_to_string(path) {
        Ok(contents) => {
            let state: HashMap<String, DeviceState> =
                toml::from_str(&contents).map_err(|e| format!("parsing {path}: {e}"))?;
            Ok(state)
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(HashMap::new()),
        Err(e) => Err(Box::new(e)),
    }
}

fn save_state(
    path: &str,
    state: &HashMap<String, DeviceState>,
) -> Result<(), Box<dyn std::error::Error>> {
    let body = toml::to_string_pretty(state)?;
    let tmp = format!("{path}.tmp");
    fs::write(&tmp, body)?;
    fs::rename(&tmp, path)?;
    Ok(())
}

/// Save the store to disk. Locks the mutex internally, so the caller must
/// NOT hold the store guard when calling this. No-ops in modes where
/// `config.state_file` is `None` (record / replay).
fn persist_state(store: &DeviceStore, state_file: Option<&str>) {
    let Some(path) = state_file else { return };
    let guard = match store.lock() {
        Ok(g) => g,
        Err(p) => p.into_inner(),
    };
    if let Err(err) = save_state(path, &guard) {
        warn!("state save to {path} failed: {err}");
    }
}

type DeviceStore = Arc<Mutex<HashMap<String, DeviceState>>>;

fn ensure_device(store: &DeviceStore, device_id: &str) -> bool {
    ensure_device_with_topic(store, device_id, None, None, now_ms())
}

fn ensure_device_with_topic(
    store: &DeviceStore,
    device_id: &str,
    topic_prefix: Option<&str>,
    model: Option<&str>,
    seen_at_ms: u64,
) -> bool {
    let mut guard = store.lock().unwrap();
    if let Some(existing) = guard.get_mut(device_id) {
        if let Some(p) = topic_prefix {
            if existing.topic_prefix.as_deref() != Some(p) {
                existing.topic_prefix = Some(p.to_string());
            }
        }
        if let Some(m) = model {
            if existing.model.as_deref() != Some(m) {
                existing.model = Some(m.to_string());
            }
        }
        existing.last_seen_at = Some(seen_at_ms);
        return false;
    }
    let mut slots: Vec<PlanSlot> = (0..PLAN_SLOTS).map(|_| PlanSlot::empty()).collect();
    let now = seen_at_ms;
    let defaults = [("07:30", 2u32), ("11:30", 1u32), ("21:00", 2u32)];
    for (i, (time, grain)) in defaults.iter().enumerate() {
        let slot = &mut slots[i];
        slot.enabled = true;
        slot.execution_time = (*time).to_string();
        slot.grain_num = *grain;
        slot.plan_id = Some(NEXT_PLAN_ID.fetch_add(1, Ordering::Relaxed));
        slot.sync_time = now;
    }
    guard.insert(
        device_id.to_string(),
        DeviceState {
            model: model.map(str::to_string),
            topic_prefix: topic_prefix.map(str::to_string),
            manual_feed_portions: 1,
            plans: slots,
            last_seen_at: Some(seen_at_ms),
            ..Default::default()
        },
    );
    true
}

fn device_topic_prefix(store: &DeviceStore, config: &Args, device_id: &str) -> String {
    if let Ok(guard) = store.lock() {
        if let Some(prefix) = guard.get(device_id).and_then(|s| s.topic_prefix.as_ref()) {
            return prefix.clone();
        }
    }
    config
        .petlibro_topic_prefixes
        .first()
        .cloned()
        .unwrap_or_else(|| "dl/PLAF203".to_string())
}

/// Update cached device settings from an incoming ATTR_PUSH_EVENT / ATTR_GET_SERVICE.
/// Returns `Some(url)` if a new non-empty `audioUrl` was observed (so the caller can
/// back it up and persist state).
fn update_device_settings_from_attrs(
    store: &DeviceStore,
    device_id: &str,
    attrs: &HashMap<String, Value>,
) -> Option<String> {
    let mut guard = match store.lock() {
        Ok(g) => g,
        Err(p) => p.into_inner(),
    };
    let st = guard.get_mut(device_id)?;
    let mut discovered_audio_url = None;

    if let Some(url) = attrs.get("audioUrl").and_then(|v| v.as_str()) {
        let url = url.trim();
        if !url.is_empty() {
            if st.audio_url.as_deref() != Some(url) {
                info!("captured audioUrl for {device_id} (preserved in state)");
                st.audio_url = Some(url.to_string());
                discovered_audio_url = Some(url.to_string());
            }
        }
    }
    if let Some(v) = attrs.get("volume").and_then(|v| v.as_u64()) {
        st.volume = Some(v.min(100) as u32);
    }
    if let Some(v) = attrs.get("enableAudio").and_then(|v| v.as_bool()) {
        st.enable_audio = Some(v);
    }
    if let Some(v) = attrs.get("lightSwitch").and_then(|v| v.as_bool()) {
        st.light_switch = Some(v);
    }
    if let Some(v) = attrs.get("lightAgingType").and_then(|v| v.as_u64()) {
        st.light_aging_type = Some(v as u32);
    }
    if let Some(v) = attrs.get("disableHardwareButton").and_then(|v| v.as_bool()) {
        st.disable_hardware_button = Some(v);
    }

    discovered_audio_url
}

enum GranarySettingOverride {
    Light(bool),
    ButtonsLock(bool),
    Volume(u32),
    AudioUrl(String),
}

fn publish_granary_settings_update(
    pet_client: &LoggedClient,
    store: &DeviceStore,
    config: &Args,
    device_id: &str,
    change: GranarySettingOverride,
) -> Result<(), rumqttc::ClientError> {
    ensure_device(store, device_id);
    let (prefix, payload) = {
        let mut guard = match store.lock() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        let st = guard.get_mut(device_id).expect("device ensured above");
        match change {
            GranarySettingOverride::Light(on) => st.light_switch = Some(on),
            GranarySettingOverride::ButtonsLock(on) => st.disable_hardware_button = Some(on),
            GranarySettingOverride::Volume(v) => st.volume = Some(v.min(100)),
            GranarySettingOverride::AudioUrl(url) => {
                st.audio_url = Some(url);
                st.enable_audio = Some(true);
            }
        }
        let prefix = st.topic_prefix.clone().unwrap_or_else(|| {
            config
                .petlibro_topic_prefixes
                .first()
                .cloned()
                .unwrap_or_else(|| "dl/PLAF203".to_string())
        });
        // Bundle all 6 Granary settings together (matching petlibro-local's observed
        // vendor app payload) and ALWAYS preserve existing audioUrl when not changing it.
        let mut obj = serde_json::Map::new();
        obj.insert("cmd".to_string(), json!("ATTR_SET_SERVICE"));
        obj.insert("ts".to_string(), json!(now_ms()));
        obj.insert("msgId".to_string(), json!(server_msg_id()));
        obj.insert("volume".to_string(), json!(st.volume.unwrap_or(50)));
        if let Some(url) = &st.audio_url {
            obj.insert("audioUrl".to_string(), json!(url));
        }
        obj.insert(
            "enableAudio".to_string(),
            json!(st.enable_audio.unwrap_or(false)),
        );
        obj.insert(
            "lightSwitch".to_string(),
            json!(st.light_switch.unwrap_or(true)),
        );
        obj.insert(
            "lightAgingType".to_string(),
            json!(st.light_aging_type.unwrap_or(1)),
        );
        obj.insert(
            "disableHardwareButton".to_string(),
            json!(st.disable_hardware_button.unwrap_or(false)),
        );
        (prefix, Value::Object(obj).to_string().into_bytes())
    };

    let topic = format!("{prefix}/{device_id}/device/service/sub");
    pet_client.publish(topic, QoS::AtLeastOnce, false, payload)
}

fn push_local_audio_clip(
    pet_client: &LoggedClient,
    store: &DeviceStore,
    config: &Args,
    device_id: &str,
    clip_name: &str,
) -> Result<String, String> {
    if !audio::validate_clip_name(clip_name) {
        return Err("invalid clip name".to_string());
    }
    if !audio::clip_path(&config.audio.dir, clip_name).exists() {
        return Err(format!("clip {clip_name}.aac not found in {}", config.audio.dir));
    }
    let Some(base_url) = config.audio.base_url.as_deref() else {
        return Err("--audio-base-url must be set so the feeder knows where to download audio".to_string());
    };
    let audio_url = format!("{}/audio/{clip_name}.aac", base_url.trim_end_matches('/'));
    publish_granary_settings_update(
        pet_client,
        store,
        config,
        device_id,
        GranarySettingOverride::AudioUrl(audio_url.clone()),
    )
    .map_err(|e| format!("mqtt publish failed: {e}"))?;
    persist_state(store, Some(&config.state_file));
    Ok(audio_url)
}

fn active_plans(slots: &[PlanSlot]) -> Vec<Value> {
    slots
        .iter()
        .filter(|s| s.enabled && s.plan_id.is_some())
        .map(|s| s.to_wire())
        .collect()
}

/// Overwrite a device's plan slots from a recorded cloud push. Used in replay
/// to stay in sync with the real plan state captured in the log, instead of
/// keeping our hard-coded defaults from `ensure_device`.
fn seed_plans_from_cloud_push(store: &DeviceStore, device_id: &str, plans: &[Value]) {
    let mut guard = match store.lock() {
        Ok(g) => g,
        Err(p) => p.into_inner(),
    };
    let state = guard.entry(device_id.to_string()).or_insert_with(|| DeviceState {
        plans: (0..PLAN_SLOTS).map(|_| PlanSlot::empty()).collect(),
        ..Default::default()
    });
    let slots = &mut state.plans;
    for slot in slots.iter_mut() {
        slot.enabled = false;
        slot.plan_id = None;
    }
    for (i, p) in plans.iter().take(PLAN_SLOTS).enumerate() {
        let slot = &mut slots[i];
        slot.enabled = true;
        if let Some(v) = p.get("planId").and_then(|x| x.as_u64()) {
            slot.plan_id = Some(v);
        }
        if let Some(t) = p.get("executionTime").and_then(|x| x.as_str()) {
            slot.execution_time = t.to_string();
        }
        if let Some(g) = p.get("grainNum").and_then(|x| x.as_u64()) {
            slot.grain_num = g as u32;
        }
        if let Some(days) = p.get("repeatDay").and_then(|x| x.as_array()) {
            slot.repeat_day = days
                .iter()
                .filter_map(|d| d.as_u64())
                .filter(|n| (1..=7).contains(n))
                .map(|n| n as u8)
                .collect();
        }
        if let Some(a) = p.get("enableAudio").and_then(|x| x.as_bool()) {
            slot.enable_audio = a;
        }
        if let Some(at) = p.get("audioTimes").and_then(|x| x.as_u64()) {
            slot.audio_times = at as u32;
        }
        if let Some(st) = p.get("syncTime").and_then(|x| x.as_u64()) {
            slot.sync_time = st;
        }
    }
}

fn build_device_config_sync_push(
    prefix: &str,
    device_id: &str,
    now_ms: u64,
) -> (String, Vec<u8>) {
    let topic = format!("{prefix}/{device_id}/device/service/sub");
    let payload = json!({
        "cmd": "DEVICE_CONFIG_SYNC",
        "ts": now_ms,
        "msgId": server_msg_id(),
        "mqttAddr": [{"host": "mqtt.us.petlibro.com", "port": 1883}],
        "httpsAddr": "api.us.petlibro.com",
        "tutkP2pRegion": "REGION_US",
    });
    (topic, payload.to_string().into_bytes())
}

fn build_feeding_plan_service_push(
    prefix: &str,
    device_id: &str,
    slots: &[PlanSlot],
    now_ms: u64,
) -> (String, Vec<u8>) {
    let topic = format!("{prefix}/{device_id}/device/service/sub");
    let payload = json!({
        "cmd": "FEEDING_PLAN_SERVICE",
        "ts": now_ms,
        "msgId": server_msg_id(),
        "plans": active_plans(slots),
    });
    (topic, payload.to_string().into_bytes())
}

/// If the device is overdue for a session handshake (config + plan push),
/// build the two push messages and stamp `last_handshake_at`. Returns an
/// empty vec when we've already pushed within `--handshake-debounce-ms`.
fn maybe_handshake(
    store: &DeviceStore,
    device_id: &str,
    config: &Args,
    now_ms: u64,
) -> Vec<(String, Vec<u8>)> {
    let mut guard = match store.lock() {
        Ok(g) => g,
        Err(p) => p.into_inner(),
    };
    let Some(state) = guard.get_mut(device_id) else {
        return Vec::new();
    };
    if let Some(last) = state.last_handshake_at {
        if now_ms.saturating_sub(last) < config.handshake_debounce_ms {
            return Vec::new();
        }
    }
    state.last_handshake_at = Some(now_ms);
    let slots = state.plans.clone();
    let prefix = state.topic_prefix.clone().unwrap_or_else(|| {
        config
            .petlibro_topic_prefixes
            .first()
            .cloned()
            .unwrap_or_else(|| "dl/PLAF203".to_string())
    });
    drop(guard);
    vec![
        build_device_config_sync_push(&prefix, device_id, now_ms),
        build_feeding_plan_service_push(&prefix, device_id, &slots, now_ms),
    ]
}

fn apply_plan_update(slot: &mut PlanSlot, field: &str, value: &str) -> bool {
    match field {
        "enabled" => {
            let v = matches!(value, "ON" | "on" | "true" | "1");
            if slot.enabled != v {
                slot.enabled = v;
                true
            } else {
                false
            }
        }
        "time" => {
            if value.len() == 5
                && value.as_bytes()[2] == b':'
                && value.as_bytes()[..2].iter().all(|c| c.is_ascii_digit())
                && value.as_bytes()[3..].iter().all(|c| c.is_ascii_digit())
            {
                if slot.execution_time != value {
                    slot.execution_time = value.to_string();
                    true
                } else {
                    false
                }
            } else {
                false
            }
        }
        "grain" => {
            if let Ok(v) = value.parse::<u32>() {
                if slot.grain_num != v {
                    slot.grain_num = v;
                    true
                } else {
                    false
                }
            } else {
                false
            }
        }
        "days" => {
            let mut set = BTreeSet::new();
            for c in value.chars() {
                if let Some(d) = c.to_digit(10) {
                    if (1..=7).contains(&d) {
                        set.insert(d as u8);
                    }
                }
            }
            if !set.is_empty() && slot.repeat_day != set {
                slot.repeat_day = set;
                true
            } else {
                false
            }
        }
        "audio" => {
            let v = matches!(value, "ON" | "on" | "true" | "1");
            if slot.enable_audio != v {
                slot.enable_audio = v;
                true
            } else {
                false
            }
        }
        "audio_times" => {
            if let Ok(v) = value.parse::<u32>() {
                if slot.audio_times != v {
                    slot.audio_times = v;
                    true
                } else {
                    false
                }
            } else {
                false
            }
        }
        _ => false,
    }
}

fn publish_feeding_plan_to_device(
    pet_client: &LoggedClient,
    store: &DeviceStore,
    config: &Args,
    device_id: &str,
    slots: &[PlanSlot],
) -> Result<(), rumqttc::ClientError> {
    let prefix = device_topic_prefix(store, config, device_id);
    let topic = format!("{prefix}/{device_id}/device/service/sub");
    let ts = now_ms();
    let payload = json!({
        "cmd": "FEEDING_PLAN_SERVICE",
        "ts": ts,
        "msgId": server_msg_id(),
        "plans": active_plans(slots),
    });
    pet_client.publish(
        topic,
        QoS::AtLeastOnce,
        false,
        payload.to_string().into_bytes(),
    )
}

fn publish_ha_plan_states(
    ha_client: &LoggedClient,
    config: &Args,
    device_id: &str,
    slots: &[PlanSlot],
) -> Result<(), rumqttc::ClientError> {
    for (i, slot) in slots.iter().enumerate() {
        let n = i + 1;
        let base = format!("{}/{}/plan/{}", config.bridge_prefix, device_id, n);
        let days: String = slot
            .repeat_day
            .iter()
            .map(|d| char::from_digit(*d as u32, 10).unwrap())
            .collect();
        let publishes: [(String, String); 6] = [
            (
                format!("{}/enabled", base),
                if slot.enabled { "ON" } else { "OFF" }.to_string(),
            ),
            (format!("{}/time", base), slot.execution_time.clone()),
            (format!("{}/grain", base), slot.grain_num.to_string()),
            (format!("{}/days", base), days),
            (
                format!("{}/audio", base),
                if slot.enable_audio { "ON" } else { "OFF" }.to_string(),
            ),
            (
                format!("{}/audio_times", base),
                slot.audio_times.to_string(),
            ),
        ];
        for (topic, payload) in publishes {
            ha_client.publish(topic, QoS::AtLeastOnce, true, payload)?;
        }
    }
    Ok(())
}

fn parse_ha_plan_topic(config: &Args, topic: &str) -> Option<(String, usize, String)> {
    let parts: Vec<&str> = topic.split('/').collect();
    if parts.len() != 6 {
        return None;
    }
    if parts[0] != config.bridge_prefix {
        return None;
    }
    if parts[2] != "plan" || parts[5] != "set" {
        return None;
    }
    let device_id = parts[1].to_string();
    let n: usize = parts[3].parse().ok()?;
    if n == 0 || n > PLAN_SLOTS {
        return None;
    }
    let field = parts[4].to_string();
    Some((device_id, n, field))
}

fn build_response(
    topic: &str,
    body: &[u8],
    base: &str,
    device_id: &str,
    store: &DeviceStore,
    config: &Args,
    now_ms: u64,
) -> Option<(String, Vec<u8>)> {
    let payload = std::str::from_utf8(body).ok()?;
    let json: Value = serde_json::from_str(payload).ok()?;
    let cmd = json.get("cmd").and_then(|v| v.as_str())?;
    if json.get("code").is_some() {
        // ACK from device for one of our pushes — do not respond.
        return None;
    }
    let msg_id = json.get("msgId").and_then(|v| v.as_str()).unwrap_or("");
    let ts = now_ms;

    let resp_topic = if topic.contains("/ntp/") {
        format!("{base}/ntp/sub")
    } else if topic.contains("/service/") {
        format!("{base}/service/sub")
    } else {
        format!("{base}/event/sub")
    };

    let resp = match cmd {
        "NTP" => {
            let device_ts = json.get("ts").and_then(|x| x.as_i64()).unwrap_or(ts as i64);
            let drift_ms = (ts as i64 - device_ts).unsigned_abs();
            let calibration_needed = drift_ms > config.calibration_tolerance_ms;
            json!({
                "cmd": "NTP",
                "ts": ts,
                "code": 0,
                "calibrationTag": calibration_needed,
                "timezone": offset_hours_at(&config.timezone, ts as i64),
            })
        }
        "DEVICE_CONFIG_SYNC" => json!({
            "cmd": "DEVICE_CONFIG_SYNC",
            "ts": ts,
            "msgId": msg_id,
            "mqttAddr": [{"host": "mqtt.us.petlibro.com", "port": 1883}],
            "httpsAddr": "api.us.petlibro.com",
            "tutkP2pRegion": "REGION_US"
        }),
        "FEEDING_PLAN_SERVICE" => {
            let plans = {
                let guard = store.lock().unwrap();
                guard
                    .get(device_id)
                    .map(|d| active_plans(&d.plans))
                    .unwrap_or_default()
            };
            json!({
                "cmd": cmd,
                "ts": ts,
                "msgId": msg_id,
                "plans": plans
            })
        }
        "GET_FEEDING_PLAN_EVENT" => {
            let plans = {
                let guard = store.lock().unwrap();
                guard
                    .get(device_id)
                    .map(|d| active_plans(&d.plans))
                    .unwrap_or_default()
            };
            json!({
                "cmd": cmd,
                "ts": ts,
                "msgId": msg_id,
                "code": 0,
                "plans": plans
            })
        }
        "GRAIN_OUTPUT_EVENT" => {
            let mut resp = json!({
                "cmd": cmd,
                "ts": ts,
                "msgId": msg_id,
                "code": 0,
            });
            // Echo execStep (GRAIN_START / GRAIN_END) back to the device — the
            // real cloud always reflects this field from the request.
            if let Some(step) = json.get("execStep").and_then(|x| x.as_str()) {
                if let Some(obj) = resp.as_object_mut() {
                    obj.insert("execStep".to_string(), Value::String(step.to_string()));
                }
            }
            resp
        }
        "DEVICE_START_EVENT" | "ATTR_PUSH_EVENT" | "ERROR_EVENT" => {
            json!({
                "cmd": cmd,
                "ts": ts,
                "msgId": msg_id,
                "code": 0
            })
        }
        _ => return None,
    };

    let resp_payload = serde_json::to_vec(&resp).ok()?;

    Some((resp_topic, resp_payload))
}

/// UTC offset (whole hours) the device should be told to use, computed for
/// the given instant — handles DST transitions over the year.
fn offset_hours_at(tz: &TimeZone, ts_ms: i64) -> i64 {
    let ts = jiff::Timestamp::from_millisecond(ts_ms).unwrap_or(jiff::Timestamp::UNIX_EPOCH);
    let zoned = ts.to_zoned(tz.clone());
    (zoned.offset().seconds() as i64) / 3600
}

/// UUIDv4 formatted as 32 hex chars without dashes — matches the cloud's
/// msgId format for cloud-initiated pushes (NTP_SYNC, FEEDING_PLAN_SERVICE,
/// DEVICE_CONFIG_SYNC). Avoids collisions with the device's `<device_id><ts>`
/// msgId format.
fn server_msg_id() -> String {
    Uuid::new_v4().simple().to_string()
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

#[derive(Debug)]
struct Args {
    mode: Mode,
    petlibro: BrokerConfig,
    cloud: BrokerConfig,
    ha: BrokerConfig,
    ha_discovery_prefix: String,
    bridge_prefix: String,
    petlibro_topic_prefixes: Vec<String>,
    ntp_sync_threshold_ms: u64,
    calibration_tolerance_ms: u64,
    handshake_debounce_ms: u64,
    state_file: String,
    timezone: TimeZone,
    ha_tls: bool,
    ha_ca_cert: Option<String>,
    cloud_tls: bool,
    cloud_ca_cert: Option<String>,
    creds_file: String,
    cloud_creds_file: Option<String>,
    log_file: Option<String>,
    replay_file: Option<String>,
    ignore_fields: Vec<String>,
    go2rtc: Go2RtcConfig,
    audio: audio::AudioConfig,
    tutk_mock_listen: Option<String>,
    tutk_mock_ip: Option<std::net::Ipv4Addr>,
    show_help: bool,
}

#[derive(Debug, Clone)]
struct Go2RtcConfig {
    enabled: bool,
    config_file: Option<String>,
    subnets: Vec<String>,
    audio: bool,
    stream_prefix: String,
    names: HashMap<String, String>,
}

#[derive(Debug, Clone, Default, serde::Serialize, serde::Deserialize)]
struct DeviceCreds {
    #[serde(skip_serializing_if = "Option::is_none", default)]
    client_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    username: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    password: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    uid: Option<String>,
}

fn load_device_creds(
    path: &str,
) -> Result<HashMap<String, DeviceCreds>, Box<dyn std::error::Error>> {
    let contents = fs::read_to_string(path)?;
    let map: HashMap<String, DeviceCreds> =
        toml::from_str(&contents).map_err(|e| format!("parsing {path}: {e}"))?;
    Ok(map)
}

fn load_device_creds_or_empty(
    path: &str,
) -> Result<HashMap<String, DeviceCreds>, Box<dyn std::error::Error>> {
    match load_device_creds(path) {
        Ok(creds) => Ok(creds),
        Err(err) => {
            if let Some(io_err) = err.downcast_ref::<io::Error>() {
                if io_err.kind() == io::ErrorKind::NotFound {
                    return Ok(HashMap::new());
                }
            }
            Err(err)
        }
    }
}

fn save_device_creds(
    path: &str,
    creds: &HashMap<String, DeviceCreds>,
) -> Result<(), Box<dyn std::error::Error>> {
    let body = toml::to_string_pretty(creds)?;
    let tmp = format!("{path}.tmp");
    fs::write(&tmp, body)?;
    fs::rename(&tmp, path)?;
    Ok(())
}

type DeviceCredStore = Arc<Mutex<HashMap<String, DeviceCreds>>>;

fn persist_device_uid(
    creds: &DeviceCredStore,
    path: &str,
    device_id: &str,
    uid: &str,
) -> Result<bool, Box<dyn std::error::Error>> {
    let snapshot = {
        let mut guard = match creds.lock() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        let entry = guard.entry(device_id.to_string()).or_default();
        if entry.uid.as_deref() == Some(uid) {
            return Ok(false);
        }
        entry.uid = Some(uid.to_string());
        guard.clone()
    };
    save_device_creds(path, &snapshot)?;
    Ok(true)
}

fn cloud_mqtt_creds(
    device_id: &str,
    creds: &DeviceCreds,
) -> Option<(String, String, String)> {
    let username = creds.username.clone()?;
    let password = creds.password.clone()?;
    let client_id = creds
        .client_id
        .clone()
        .unwrap_or_else(|| device_id.to_string());
    Some((client_id, username, password))
}

fn cloud_ready_device_count(creds: &HashMap<String, DeviceCreds>) -> usize {
    creds
        .iter()
        .filter(|(device_id, entry)| cloud_mqtt_creds(device_id, entry).is_some())
        .count()
}

#[derive(Clone, Debug)]
struct BrokerConfig {
    host: String,
    port: u16,
    username: Option<String>,
    password: Option<String>,
    client_id: String,
}

fn default_args() -> Args {
    Args {
        mode: Mode::Bridge,
        petlibro: BrokerConfig {
            host: "mqtt.us.petlibro.com".to_string(),
            port: 1883,
            username: None,
            password: None,
            client_id: format!("petlibro-bridge-{}", now_ms()),
        },
        cloud: BrokerConfig {
            host: "mqtt.us.petlibro.com".to_string(),
            port: 1883,
            username: None,
            password: None,
            client_id: format!("petlibro-relay-{}", now_ms()),
        },
        ha: BrokerConfig {
            host: "localhost".to_string(),
            port: 1883,
            username: None,
            password: None,
            client_id: format!("petlibro-ha-{}", now_ms()),
        },
        ha_discovery_prefix: "homeassistant".to_string(),
        bridge_prefix: "petlibro".to_string(),
        petlibro_topic_prefixes: vec!["dl/PLAF203".to_string(), "dl/PLAF103".to_string()],
        ntp_sync_threshold_ms: 300_000,
        calibration_tolerance_ms: 5_000,
        handshake_debounce_ms: 300_000,
        state_file: "state.toml".to_string(),
        timezone: TimeZone::system(),
        ha_tls: false,
        ha_ca_cert: None,
        cloud_tls: false,
        cloud_ca_cert: None,
        creds_file: "creds.toml".to_string(),
        cloud_creds_file: None,
        log_file: None,
        replay_file: None,
        ignore_fields: vec![
            "ts".to_string(),
            "msgId".to_string(),
            "syncTime".to_string(),
            "planId".to_string(),
        ],
        go2rtc: Go2RtcConfig {
            enabled: true,
            config_file: None,
            subnets: Vec::new(),
            audio: true,
            stream_prefix: "petlibro_".to_string(),
            names: HashMap::new(),
        },
        audio: audio::AudioConfig::default(),
        tutk_mock_listen: None,
        tutk_mock_ip: None,
        show_help: false,
    }
}

fn parse_args(argv: Vec<String>) -> Result<Args, Box<dyn std::error::Error>> {
    let mut args = default_args();
    let mut custom_prefixes: Vec<String> = Vec::new();
    let mut it = argv.into_iter();
    let _program = it.next();

    while let Some(arg) = it.next() {
        match arg.as_str() {
            "-h" | "--help" => {
                args.show_help = true;
            }
            "--mode" => {
                let val = it.next().ok_or("missing value for --mode")?;
                args.mode = Mode::parse(&val)?;
            }
            "--log-file" => {
                args.log_file = Some(it.next().ok_or("missing value for --log-file")?);
            }
            "--replay-file" => {
                args.replay_file =
                    Some(it.next().ok_or("missing value for --replay-file")?);
            }
            "--ignore-fields" => {
                let val = it.next().ok_or("missing value for --ignore-fields")?;
                args.ignore_fields = val
                    .split(',')
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty())
                    .collect();
            }
            "--cloud-host" => {
                args.cloud.host = it.next().ok_or("missing value for --cloud-host")?;
            }
            "--cloud-port" => {
                let val = it.next().ok_or("missing value for --cloud-port")?;
                args.cloud.port = val.parse()?;
            }
            "--cloud-tls" => {
                args.cloud_tls = true;
            }
            "--cloud-ca-cert" => {
                args.cloud_ca_cert =
                    Some(it.next().ok_or("missing value for --cloud-ca-cert")?);
            }
            "--creds-file" => {
                args.creds_file = it.next().ok_or("missing value for --creds-file")?;
            }
            "--cloud-creds-file" => {
                args.cloud_creds_file =
                    Some(it.next().ok_or("missing value for --cloud-creds-file")?);
            }
            "--petlibro-host" => {
                args.petlibro.host = it.next().ok_or("missing value for --petlibro-host")?;
            }
            "--petlibro-port" => {
                let val = it.next().ok_or("missing value for --petlibro-port")?;
                args.petlibro.port = val.parse()?;
            }
            "--petlibro-username" => {
                args.petlibro.username =
                    Some(it.next().ok_or("missing value for --petlibro-username")?);
            }
            "--petlibro-password" => {
                args.petlibro.password =
                    Some(it.next().ok_or("missing value for --petlibro-password")?);
            }
            "--petlibro-client-id" => {
                args.petlibro.client_id =
                    it.next().ok_or("missing value for --petlibro-client-id")?;
            }
            "--ha-host" => {
                args.ha.host = it.next().ok_or("missing value for --ha-host")?;
            }
            "--ha-port" => {
                let val = it.next().ok_or("missing value for --ha-port")?;
                args.ha.port = val.parse()?;
            }
            "--ha-username" => {
                args.ha.username = Some(it.next().ok_or("missing value for --ha-username")?);
            }
            "--ha-password" => {
                args.ha.password = Some(it.next().ok_or("missing value for --ha-password")?);
            }
            "--ha-client-id" => {
                args.ha.client_id = it.next().ok_or("missing value for --ha-client-id")?;
            }
            "--ha-discovery-prefix" => {
                args.ha_discovery_prefix =
                    it.next().ok_or("missing value for --ha-discovery-prefix")?;
            }
            "--ha-tls" => {
                args.ha_tls = true;
            }
            "--ha-ca-cert" => {
                args.ha_ca_cert = Some(it.next().ok_or("missing value for --ha-ca-cert")?);
            }
            "--bridge-prefix" => {
                args.bridge_prefix = it.next().ok_or("missing value for --bridge-prefix")?;
            }
            "--petlibro-topic-prefix" => {
                custom_prefixes
                    .push(it.next().ok_or("missing value for --petlibro-topic-prefix")?);
            }
            "--no-audio-server" => {
                args.audio.enabled = false;
            }
            "--audio-listen" => {
                args.audio.listen = it.next().ok_or("missing value for --audio-listen")?;
            }
            "--audio-dir" => {
                args.audio.dir = it.next().ok_or("missing value for --audio-dir")?;
            }
            "--audio-base-url" => {
                args.audio.base_url = Some(it.next().ok_or("missing value for --audio-base-url")?);
            }
            "--tutk-mock-listen" => {
                args.tutk_mock_listen =
                    Some(it.next().ok_or("missing value for --tutk-mock-listen")?);
            }
            "--tutk-mock-ip" => {
                let raw = it.next().ok_or("missing value for --tutk-mock-ip")?;
                args.tutk_mock_ip = Some(
                    raw.parse()
                        .map_err(|_| format!("invalid IPv4 for --tutk-mock-ip: {raw}"))?,
                );
            }
            "--ntp-sync-threshold-ms" => {
                let val = it.next().ok_or("missing value for --ntp-sync-threshold-ms")?;
                args.ntp_sync_threshold_ms = val.parse()?;
            }
            "--calibration-tolerance-ms" => {
                let val = it
                    .next()
                    .ok_or("missing value for --calibration-tolerance-ms")?;
                args.calibration_tolerance_ms = val.parse()?;
            }
            "--handshake-debounce-ms" => {
                let val = it
                    .next()
                    .ok_or("missing value for --handshake-debounce-ms")?;
                args.handshake_debounce_ms = val.parse()?;
            }
            "--state-file" => {
                args.state_file = it.next().ok_or("missing value for --state-file")?;
            }
            "--timezone" => {
                let val = it.next().ok_or("missing value for --timezone")?;
                args.timezone = TimeZone::get(&val)
                    .map_err(|e| format!("invalid --timezone {val:?}: {e}"))?;
            }
            "--no-go2rtc" => {
                args.go2rtc.enabled = false;
            }
            "--go2rtc-config-file" => {
                args.go2rtc.config_file =
                    Some(it.next().ok_or("missing value for --go2rtc-config-file")?);
            }
            "--go2rtc-subnet" => {
                let val = it.next().ok_or("missing value for --go2rtc-subnet")?;
                args.go2rtc.subnets.push(val);
            }
            "--go2rtc-no-audio" => {
                args.go2rtc.audio = false;
            }
            "--go2rtc-stream-prefix" => {
                args.go2rtc.stream_prefix =
                    it.next().ok_or("missing value for --go2rtc-stream-prefix")?;
            }
            "--go2rtc-name" => {
                let val = it.next().ok_or("missing value for --go2rtc-name")?;
                let (device, name) = val
                    .split_once('=')
                    .ok_or("--go2rtc-name expects DEVICE_ID=stream_name")?;
                if device.is_empty() || name.is_empty() {
                    return Err("--go2rtc-name expects DEVICE_ID=stream_name".into());
                }
                args.go2rtc
                    .names
                    .insert(device.to_string(), name.to_string());
            }
            other => {
                return Err(format!("unknown argument: {other}").into());
            }
        }
    }

    args.ha_discovery_prefix = normalize_prefix(args.ha_discovery_prefix);
    args.bridge_prefix = normalize_prefix(args.bridge_prefix);
    if !custom_prefixes.is_empty() {
        args.petlibro_topic_prefixes = custom_prefixes;
    }
    args.petlibro_topic_prefixes = args
        .petlibro_topic_prefixes
        .into_iter()
        .map(normalize_prefix)
        .filter(|p| !p.is_empty())
        .collect();

    Ok(args)
}

fn print_usage() {
    println!(
        "Usage: petli_mock_cloud [options]\n\
\n\
Modes:\n\
  --mode bridge   (default) Act as the Petlibro cloud; mirror state to HA.\n\
  --mode record   Transparent MITM: relay every message between the local\n\
                  (device-facing) broker and the real cloud, log everything.\n\
  --mode replay   Read a recorded log, run incoming messages through the\n\
                  response logic, compare outputs to the recorded replies.\n\
\n\
Logging (bridge & record):\n\
  --log-file <path>           JSONL log of every MQTT message. Use \"-\" for stdout.\n\
\n\
Replay options:\n\
  --replay-file <path>        JSONL log to replay (required with --mode replay)\n\
  --ignore-fields <a,b,...>   Comma-separated JSON keys to ignore when comparing.\n\
                              Default: ts,msgId,syncTime,planId\n\
\n\
Local (device-facing) MQTT broker:\n\
  --petlibro-host <h>         Petlibro MQTT host (default: mqtt.us.petlibro.com)\n\
  --petlibro-port <p>         Petlibro MQTT port (default: 1883)\n\
  --petlibro-username <u>     Petlibro MQTT username\n\
  --petlibro-password <p>     Petlibro MQTT password\n\
  --petlibro-client-id <id>   Petlibro MQTT client ID\n\
\n\
Real cloud MQTT broker (record mode):\n\
  --cloud-host <h>            Cloud MQTT host (default: mqtt.us.petlibro.com)\n\
  --cloud-port <p>            Cloud MQTT port (default: 1883)\n\
  --cloud-tls                 Enable TLS for cloud MQTT\n\
  --cloud-ca-cert <path>      CA certificate PEM for cloud MQTT (optional)\n\
  --creds-file <path>         TOML file for per-device cloud creds and persisted\n\
                              Petlibro camera UIDs (default: creds.toml).\n\
  --cloud-creds-file <path>   Record-mode cloud creds file. Overrides --creds-file\n\
                              for record mode and UID persistence. Example:\n\
                                [AF03043AB461CB17K]\n\
                                client_id = \"...\"\n\
                                username  = \"...\"\n\
                                password  = \"...\"\n\
                                uid       = \"RB1MPFYGK3XYKN98111A\"\n\
\n\
HomeAssistant MQTT (bridge mode):\n\
  --ha-host <h>               HomeAssistant MQTT host (default: localhost)\n\
  --ha-port <p>               HomeAssistant MQTT port (default: 1883)\n\
  --ha-username <u>           HomeAssistant MQTT username\n\
  --ha-password <p>           HomeAssistant MQTT password\n\
  --ha-client-id <id>         HomeAssistant MQTT client ID\n\
  --ha-discovery-prefix <p>   HA discovery prefix (default: homeassistant)\n\
  --ha-tls                    Enable TLS for HomeAssistant MQTT\n\
  --ha-ca-cert <path>         CA certificate PEM for HA MQTT (optional)\n\
\n\
Misc:\n\
  --bridge-prefix <p>         Bridge topic prefix (default: petlibro)\n\
  --petlibro-topic-prefix <p> Petlibro topic prefix (repeatable; default: dl/PLAF203 & dl/PLAF103)\n\
  --no-audio-server           Disable the local voice clip HTTP server\n\
  --audio-listen <addr>       Bind address for local audio HTTP server (default: 0.0.0.0:8088)\n\
  --audio-dir <path>          Directory for stored/backed-up .aac clips (default: audio)\n\
  --audio-base-url <url>      LAN base URL feeders use to fetch clips (e.g. http://192.168.1.50:8088)\n\
  --tutk-mock-listen <addr>   Bind UDP address for local TUTK master/registration mock (e.g. 0.0.0.0:10240)\n\
  --tutk-mock-ip <ipv4>       LAN IPv4 advertised by local TUTK mock (e.g. 192.168.1.10)\n\
  --ntp-sync-threshold-ms <n> Trigger NTP_SYNC when device ts drift exceeds this (default: 300000)\n\
  --calibration-tolerance-ms <n>\n\
                              Set NTP.calibrationTag=false when device ts drift is\n\
                              within this many ms; true otherwise (default: 5000)\n\
  --handshake-debounce-ms <n> Don't repush DEVICE_CONFIG_SYNC + FEEDING_PLAN_SERVICE\n\
                              within this many ms of the previous push for a device\n\
                              (default: 300000; bridge mode only)\n\
  --state-file <path>         TOML file persisting device plan state across restarts.\n\
                              Bridge mode loads on startup and saves on every change.\n\
                              Record/replay ignore it. (default: state.toml)\n\
  --timezone <name>           IANA tz name; the UTC offset (hours) at the response\n\
                              instant is sent to the device. Default: system tz.\n\
                              Examples: Europe/Berlin, America/Los_Angeles, UTC\n\
  --no-go2rtc                 Disable the embedded go2rtc media server.\n\
                              By default bridge and record modes start embedded\n\
                              go2rtc and add Petlibro streams when MQTT reports a UID.\n\
  --go2rtc-config-file <path> Optional go2rtc YAML loaded by the embedded server.\n\
  --go2rtc-subnet <cidr>      Optional IPv4 CIDR passed to petlibro:// UID discovery.\n\
                              Repeat for multiple routed subnets.\n\
  --go2rtc-no-audio           Do not append audio=true to auto-created streams.\n\
  --go2rtc-stream-prefix <p>  Prefix for default stream names (default: petlibro_).\n\
  --go2rtc-name <id=name>     Friendly stream name for a Petlibro device id.\n\
                              Repeat for multiple devices.\n\
  -h, --help                  Show this help message\n"
    );
}

fn normalize_prefix(mut prefix: String) -> String {
    while prefix.ends_with('/') {
        prefix.pop();
    }
    prefix
}

fn start_go2rtc(config: &Go2RtcConfig) -> Result<(), Box<dyn std::error::Error>> {
    let yaml = match &config.config_file {
        Some(path) => fs::read_to_string(path)
            .map_err(|err| format!("reading go2rtc config file {path}: {err}"))?,
        None => String::new(),
    };
    let yaml = CString::new(yaml).map_err(|_| "go2rtc config contains an interior NUL byte")?;
    let rc = unsafe { Go2RTCStart(yaml.as_ptr()) };
    if rc == 0 {
        info!("embedded go2rtc started");
        Ok(())
    } else {
        Err(format!("embedded go2rtc start failed: {}", go2rtc_last_error()).into())
    }
}

fn device_creds_path(config: &Args) -> &str {
    config
        .cloud_creds_file
        .as_deref()
        .unwrap_or(&config.creds_file)
}

fn register_saved_go2rtc_streams(
    config: &Go2RtcConfig,
    creds: &HashMap<String, DeviceCreds>,
) -> HashMap<String, String> {
    let mut registered = HashMap::new();
    for (device_id, entry) in creds {
        let Some(uid) = entry.uid.as_deref() else {
            continue;
        };
        match register_go2rtc_stream(config, device_id, uid) {
            Ok(name) => {
                info!("registered saved go2rtc stream {name} for {device_id} uid={uid}");
                registered.insert(device_id.clone(), uid.to_string());
            }
            Err(err) => {
                warn!("saved go2rtc stream registration failed for {device_id}: {err}");
            }
        }
    }
    registered
}

fn handle_discovered_uid(
    config: &Args,
    creds_store: &DeviceCredStore,
    creds_path: &str,
    registered: &mut HashMap<String, String>,
    device_id: &str,
    uid: &str,
) {
    match persist_device_uid(creds_store, creds_path, device_id, uid) {
        Ok(true) => info!("persisted Petlibro UID for {device_id} to {creds_path}"),
        Ok(false) => {}
        Err(err) => warn!("failed to persist Petlibro UID for {device_id}: {err}"),
    }

    if !config.go2rtc.enabled {
        return;
    }
    let changed = registered
        .get(device_id)
        .map(|known| known != uid)
        .unwrap_or(true);
    if !changed {
        return;
    }
    match register_go2rtc_stream(&config.go2rtc, device_id, uid) {
        Ok(name) => {
            info!("registered go2rtc stream {name} for {device_id} uid={uid}");
            registered.insert(device_id.to_string(), uid.to_string());
        }
        Err(err) => {
            warn!("go2rtc stream registration failed for {device_id}: {err}");
        }
    }
}

fn register_go2rtc_stream(
    config: &Go2RtcConfig,
    device_id: &str,
    uid: &str,
) -> Result<String, String> {
    let name = go2rtc_stream_name(config, device_id);
    let source = go2rtc_petlibro_source(config, uid);
    let cname = CString::new(name.clone()).map_err(|_| "stream name contains NUL".to_string())?;
    let csource =
        CString::new(source.clone()).map_err(|_| "stream source contains NUL".to_string())?;
    let rc = unsafe { Go2RTCAddStream(cname.as_ptr(), csource.as_ptr()) };
    if rc == 0 {
        Ok(name)
    } else {
        Err(go2rtc_last_error())
    }
}

fn go2rtc_stream_name(config: &Go2RtcConfig, device_id: &str) -> String {
    config
        .names
        .get(device_id)
        .cloned()
        .unwrap_or_else(|| format!("{}{}", config.stream_prefix, device_id))
}

fn go2rtc_petlibro_source(config: &Go2RtcConfig, uid: &str) -> String {
    let mut source = format!("petlibro://?uid={}", query_escape(uid));
    if config.audio {
        source.push_str("&audio=true");
    }
    for subnet in &config.subnets {
        source.push_str("&subnet=");
        source.push_str(&query_escape(subnet));
    }
    source
}

fn parse_device_start_uid(payload: Option<&Value>) -> Option<String> {
    let payload = payload?;
    if payload.get("cmd").and_then(|v| v.as_str()) != Some("DEVICE_START_EVENT") {
        return None;
    }
    let uid = payload.get("uuid").and_then(|v| v.as_str())?;
    if uid.len() == 20 {
        Some(uid.to_string())
    } else {
        None
    }
}

fn go2rtc_last_error() -> String {
    let ptr = unsafe { Go2RTCLastError() };
    if ptr.is_null() {
        return "unknown error".to_string();
    }
    let msg = unsafe { CStr::from_ptr(ptr) }
        .to_string_lossy()
        .into_owned();
    unsafe { Go2RTCFreeString(ptr) };
    if msg.is_empty() {
        "unknown error".to_string()
    } else {
        msg
    }
}

fn query_escape(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for b in value.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'~' => {
                out.push(b as char)
            }
            _ => out.push_str(&format!("%{b:02X}")),
        }
    }
    out
}

struct TopicInfo {
    model: String,
    topic_prefix: String,
    device_id: String,
    base: String,
}

fn extract_topic_info(topic: &str) -> Option<TopicInfo> {
    let parts: Vec<&str> = topic.split('/').collect();
    let device_idx = parts.iter().position(|part| *part == "device")?;
    if device_idx < 2 {
        return None;
    }
    let device_id = parts.get(device_idx - 1)?.to_string();
    let model = parts.get(device_idx - 2)?.to_string();
    let topic_prefix = parts[..device_idx - 1].join("/");
    let base = parts[..=device_idx].join("/");
    Some(TopicInfo {
        model,
        topic_prefix,
        device_id,
        base,
    })
}

fn extract_device_id_and_base(topic: &str) -> Option<(String, String)> {
    let info = extract_topic_info(topic)?;
    Some((info.device_id, info.base))
}

fn publish_ha_device_discovery(
    ha_client: &LoggedClient,
    config: &Args,
    device_id: &str,
    model: &str,
    attrs: &HashSet<String>,
) -> Result<(), ClientError> {
    // Earlier versions of this bridge published a single device-based
    // discovery message at <prefix>/device/petlibro_<id>/config. Home Assistant
    // will reject the new per-entity discovery as "conflicting" while that
    // older retained message still exists, so clear it first. An empty
    // retained payload tells HA to drop the entities it owned. This is
    // idempotent — republishing to an already-empty topic is a no-op.
    let legacy_topic = format!(
        "{}/device/petlibro_{}/config",
        config.ha_discovery_prefix, device_id
    );
    ha_client.publish(legacy_topic, QoS::AtLeastOnce, true, Vec::<u8>::new())?;

    let device = json!({
        "identifiers": [format!("petlibro_{}", device_id)],
        "name": format!("Petlibro {} ({})", model, device_id),
        "manufacturer": "Petlibro",
        "model": model
    });
    let origin = json!({
        "name": "petlibro-bridge",
        "sw": "0.2.0",
        "url": "https://github.com/bobobo1618/catbro-server"
    });

    let event_state = format!("{}/{}/event", config.bridge_prefix, device_id);
    let feed_cmd = format!("{}/{}/command/feed", config.bridge_prefix, device_id);
    let portions_state = format!("{}/{}/control/manual_feed_portions", config.bridge_prefix, device_id);
    let portions_cmd = format!("{}/{}/command/manual_feed_portions", config.bridge_prefix, device_id);
    let light_state = format!("{}/{}/control/light", config.bridge_prefix, device_id);
    let light_cmd = format!("{}/{}/command/light", config.bridge_prefix, device_id);
    let lock_state = format!("{}/{}/control/buttons_lock", config.bridge_prefix, device_id);
    let lock_cmd = format!("{}/{}/command/buttons_lock", config.bridge_prefix, device_id);
    let volume_state = format!("{}/{}/control/volume", config.bridge_prefix, device_id);
    let volume_cmd = format!("{}/{}/command/volume", config.bridge_prefix, device_id);
    let push_audio_cmd = format!("{}/{}/command/push_audio", config.bridge_prefix, device_id);

    publish_entity_discovery(
        ha_client,
        config,
        &device,
        &origin,
        device_id,
        "sensor",
        "event",
        json!({
            "name": format!("Petlibro {} Event", device_id),
            "unique_id": format!("petlibro_{}_event", device_id),
            "state_topic": event_state,
            "value_template": "{{ value_json.cmd }}",
            "json_attributes_topic": event_state
        }),
    )?;

    let stat_base = format!("{}/{}/stat", config.bridge_prefix, device_id);
    publish_entity_discovery(
        ha_client,
        config,
        &device,
        &origin,
        device_id,
        "sensor",
        "last_feed_time",
        json!({
            "name": format!("Petlibro {} Last Feed Time", device_id),
            "unique_id": format!("petlibro_{}_last_feed_time", device_id),
            "state_topic": format!("{stat_base}/last_feed_time"),
            "device_class": "timestamp",
            "icon": "mdi:clock-outline"
        }),
    )?;
    publish_entity_discovery(
        ha_client,
        config,
        &device,
        &origin,
        device_id,
        "sensor",
        "today_feedings",
        json!({
            "name": format!("Petlibro {} Today Feedings", device_id),
            "unique_id": format!("petlibro_{}_today_feedings", device_id),
            "state_topic": format!("{stat_base}/today_feedings"),
            "state_class": "total_increasing",
            "icon": "mdi:counter"
        }),
    )?;
    publish_entity_discovery(
        ha_client,
        config,
        &device,
        &origin,
        device_id,
        "sensor",
        "today_portions",
        json!({
            "name": format!("Petlibro {} Today Portions", device_id),
            "unique_id": format!("petlibro_{}_today_portions", device_id),
            "state_topic": format!("{stat_base}/today_portions"),
            "unit_of_measurement": "portions",
            "state_class": "total_increasing",
            "icon": "mdi:bowl-mix"
        }),
    )?;

    publish_entity_discovery(
        ha_client,
        config,
        &device,
        &origin,
        device_id,
        "button",
        "manual_feed",
        json!({
            "name": format!("Petlibro {} Manual Feed", device_id),
            "unique_id": format!("petlibro_{}_manual_feed", device_id),
            "command_topic": feed_cmd,
            "payload_press": "PRESS",
            "icon": "mdi:food-drumstick"
        }),
    )?;

    publish_entity_discovery(
        ha_client,
        config,
        &device,
        &origin,
        device_id,
        "number",
        "manual_feed_portions",
        json!({
            "name": format!("Petlibro {} Manual Feed Portions", device_id),
            "unique_id": format!("petlibro_{}_manual_feed_portions", device_id),
            "state_topic": portions_state,
            "command_topic": portions_cmd,
            "min": 1,
            "max": 12,
            "step": 1,
            "mode": "box",
            "icon": "mdi:counter"
        }),
    )?;

    publish_entity_discovery(
        ha_client,
        config,
        &device,
        &origin,
        device_id,
        "switch",
        "light",
        json!({
            "name": format!("Petlibro {} Indicator Light", device_id),
            "unique_id": format!("petlibro_{}_light", device_id),
            "state_topic": light_state,
            "command_topic": light_cmd,
            "payload_on": "ON",
            "payload_off": "OFF",
            "icon": "mdi:led-on"
        }),
    )?;

    publish_entity_discovery(
        ha_client,
        config,
        &device,
        &origin,
        device_id,
        "switch",
        "buttons_lock",
        json!({
            "name": format!("Petlibro {} Buttons Lock", device_id),
            "unique_id": format!("petlibro_{}_buttons_lock", device_id),
            "state_topic": lock_state,
            "command_topic": lock_cmd,
            "payload_on": "ON",
            "payload_off": "OFF",
            "icon": "mdi:lock"
        }),
    )?;

    publish_entity_discovery(
        ha_client,
        config,
        &device,
        &origin,
        device_id,
        "number",
        "volume",
        json!({
            "name": format!("Petlibro {} Volume", device_id),
            "unique_id": format!("petlibro_{}_volume", device_id),
            "state_topic": volume_state,
            "command_topic": volume_cmd,
            "min": 0,
            "max": 100,
            "step": 5,
            "icon": "mdi:volume-high"
        }),
    )?;

    publish_entity_discovery(
        ha_client,
        config,
        &device,
        &origin,
        device_id,
        "text",
        "push_audio",
        json!({
            "name": format!("Petlibro {} Push Voice Clip", device_id),
            "unique_id": format!("petlibro_{}_push_audio", device_id),
            "command_topic": push_audio_cmd,
            "pattern": "^[a-z0-9_-]{1,40}$",
            "icon": "mdi:microphone"
        }),
    )?;

    for key in attrs.iter() {
        let state_topic = format!("{}/{}/attr/{}", config.bridge_prefix, device_id, key);
        let mut component = serde_json::Map::new();
        component.insert(
            "name".to_string(),
            json!(format!("Petlibro {} {}", device_id, key)),
        );
        component.insert(
            "unique_id".to_string(),
            json!(format!("petlibro_{}_attr_{}", device_id, key)),
        );
        component.insert("state_topic".to_string(), json!(state_topic));

        if let Some(meta) = attr_metadata(key) {
            if let Some(unit) = meta.unit {
                component.insert("unit_of_measurement".to_string(), json!(unit));
            }
            if let Some(device_class) = meta.device_class {
                component.insert("device_class".to_string(), json!(device_class));
            }
            if let Some(state_class) = meta.state_class {
                component.insert("state_class".to_string(), json!(state_class));
            }
            if let Some(icon) = meta.icon {
                component.insert("icon".to_string(), json!(icon));
            }
        }

        publish_entity_discovery(
            ha_client,
            config,
            &device,
            &origin,
            device_id,
            "sensor",
            &format!("attr_{}", key),
            Value::Object(component),
        )?;
    }

    for n in 1..=PLAN_SLOTS {
        publish_plan_slot_discovery(ha_client, config, &device, &origin, device_id, n)?;
    }

    Ok(())
}

fn publish_entity_discovery(
    ha_client: &LoggedClient,
    config: &Args,
    device: &Value,
    origin: &Value,
    device_id: &str,
    component: &str,
    object_id: &str,
    mut entity: Value,
) -> Result<(), ClientError> {
    if let Some(obj) = entity.as_object_mut() {
        obj.insert("device".to_string(), device.clone());
        obj.insert("origin".to_string(), origin.clone());
    }
    let topic = format!(
        "{}/{}/petlibro_{}/{}/config",
        config.ha_discovery_prefix, component, device_id, object_id
    );
    ha_client.publish(topic, QoS::AtLeastOnce, true, entity.to_string())
}

fn publish_plan_slot_discovery(
    ha_client: &LoggedClient,
    config: &Args,
    device: &Value,
    origin: &Value,
    device_id: &str,
    n: usize,
) -> Result<(), ClientError> {
    let base = format!("{}/{}/plan/{}", config.bridge_prefix, device_id, n);

    publish_entity_discovery(
        ha_client,
        config,
        device,
        origin,
        device_id,
        "switch",
        &format!("plan_{}_enabled", n),
        json!({
            "name": format!("Petlibro {} Plan {} Enabled", device_id, n),
            "unique_id": format!("petlibro_{}_plan_{}_enabled", device_id, n),
            "state_topic": format!("{}/enabled", base),
            "command_topic": format!("{}/enabled/set", base),
            "payload_on": "ON",
            "payload_off": "OFF"
        }),
    )?;

    publish_entity_discovery(
        ha_client,
        config,
        device,
        origin,
        device_id,
        "text",
        &format!("plan_{}_time", n),
        json!({
            "name": format!("Petlibro {} Plan {} Time", device_id, n),
            "unique_id": format!("petlibro_{}_plan_{}_time", device_id, n),
            "state_topic": format!("{}/time", base),
            "command_topic": format!("{}/time/set", base),
            "pattern": "^([01][0-9]|2[0-3]):[0-5][0-9]$",
            "min": 5,
            "max": 5
        }),
    )?;

    publish_entity_discovery(
        ha_client,
        config,
        device,
        origin,
        device_id,
        "number",
        &format!("plan_{}_grain", n),
        json!({
            "name": format!("Petlibro {} Plan {} Portions", device_id, n),
            "unique_id": format!("petlibro_{}_plan_{}_grain", device_id, n),
            "state_topic": format!("{}/grain", base),
            "command_topic": format!("{}/grain/set", base),
            "min": 1,
            "max": 10,
            "step": 1,
            "mode": "box"
        }),
    )?;

    publish_entity_discovery(
        ha_client,
        config,
        device,
        origin,
        device_id,
        "text",
        &format!("plan_{}_days", n),
        json!({
            "name": format!("Petlibro {} Plan {} Days", device_id, n),
            "unique_id": format!("petlibro_{}_plan_{}_days", device_id, n),
            "state_topic": format!("{}/days", base),
            "command_topic": format!("{}/days/set", base),
            "pattern": "^[1-7]{1,7}$",
            "min": 1,
            "max": 7
        }),
    )?;

    publish_entity_discovery(
        ha_client,
        config,
        device,
        origin,
        device_id,
        "switch",
        &format!("plan_{}_audio", n),
        json!({
            "name": format!("Petlibro {} Plan {} Audio", device_id, n),
            "unique_id": format!("petlibro_{}_plan_{}_audio", device_id, n),
            "state_topic": format!("{}/audio", base),
            "command_topic": format!("{}/audio/set", base),
            "payload_on": "ON",
            "payload_off": "OFF"
        }),
    )?;

    publish_entity_discovery(
        ha_client,
        config,
        device,
        origin,
        device_id,
        "number",
        &format!("plan_{}_audio_times", n),
        json!({
            "name": format!("Petlibro {} Plan {} Audio Times", device_id, n),
            "unique_id": format!("petlibro_{}_plan_{}_audio_times", device_id, n),
            "state_topic": format!("{}/audio_times", base),
            "command_topic": format!("{}/audio_times/set", base),
            "min": 1,
            "max": 10,
            "step": 1,
            "mode": "box"
        }),
    )?;

    Ok(())
}

fn publish_ha_event(
    ha_client: &LoggedClient,
    config: &Args,
    device_id: &str,
    payload: &[u8],
) -> Result<(), rumqttc::ClientError> {
    let state_topic = format!("{}/{}/event", config.bridge_prefix, device_id);
    ha_client.publish(state_topic, QoS::AtLeastOnce, true, payload)
}

fn publish_ha_attribute_states(
    ha_client: &LoggedClient,
    config: &Args,
    device_id: &str,
    attrs: &HashMap<String, Value>,
) -> Result<(), rumqttc::ClientError> {
    for (key, value) in attrs {
        if !attr_allowed(key) {
            continue;
        }
        let state_topic = format!("{}/{}/attr/{}", config.bridge_prefix, device_id, key);
        let payload = match value {
            Value::String(val) => val.clone(),
            Value::Number(num) => num.to_string(),
            Value::Bool(val) => val.to_string(),
            Value::Null => "null".to_string(),
            other => other.to_string(),
        };
        ha_client.publish(state_topic, QoS::AtLeastOnce, true, payload)?;
    }
    Ok(())
}

fn parse_ha_command_topic(config: &Args, topic: &str) -> Option<(String, String)> {
    let parts: Vec<&str> = topic.split('/').collect();
    if parts.len() < 4 {
        return None;
    }
    if parts[0] != config.bridge_prefix {
        return None;
    }
    if parts[2] != "command" {
        return None;
    }
    Some((parts[1].to_string(), parts[3].to_string()))
}

fn publish_ha_control_states(
    ha_client: &LoggedClient,
    config: &Args,
    store: &DeviceStore,
    device_id: &str,
) {
    let snapshot = {
        let guard = match store.lock() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        guard.get(device_id).cloned()
    };
    let Some(st) = snapshot else { return };
    let base = format!("{}/{}/control", config.bridge_prefix, device_id);
    log_publish(
        ha_client.publish(
            format!("{base}/manual_feed_portions"),
            QoS::AtLeastOnce,
            true,
            st.manual_feed_portions.clamp(1, 12).to_string(),
        ),
        "ha control portions",
    );
    if let Some(on) = st.light_switch {
        log_publish(
            ha_client.publish(
                format!("{base}/light"),
                QoS::AtLeastOnce,
                true,
                if on { "ON" } else { "OFF" },
            ),
            "ha control light",
        );
    }
    if let Some(on) = st.disable_hardware_button {
        log_publish(
            ha_client.publish(
                format!("{base}/buttons_lock"),
                QoS::AtLeastOnce,
                true,
                if on { "ON" } else { "OFF" },
            ),
            "ha control buttons_lock",
        );
    }
    if let Some(vol) = st.volume {
        log_publish(
            ha_client.publish(
                format!("{base}/volume"),
                QoS::AtLeastOnce,
                true,
                vol.min(100).to_string(),
            ),
            "ha control volume",
        );
    }
    publish_ha_feeding_stats(ha_client, config, store, device_id);
}

fn local_date_str(tz: &TimeZone) -> String {
    jiff::Timestamp::now()
        .to_zoned(tz.clone())
        .strftime("%Y-%m-%d")
        .to_string()
}

fn record_feeding_if_completed(
    store: &DeviceStore,
    device_id: &str,
    payload: &[u8],
    tz: &TimeZone,
) -> bool {
    let Ok(val) = serde_json::from_slice::<Value>(payload) else {
        return false;
    };
    if val.get("cmd").and_then(|v| v.as_str()) != Some("GRAIN_OUTPUT_EVENT") {
        return false;
    }
    if val.get("execStep").and_then(|v| v.as_str()) != Some("GRAIN_END") {
        return false;
    }
    let actual = val
        .get("actualGrainNum")
        .and_then(|v| v.as_u64())
        .unwrap_or(0) as u32;
    let expect = val
        .get("expectGrainNum")
        .and_then(|v| v.as_u64())
        .unwrap_or(0) as u32;
    let portions = if actual > 0 { actual } else { expect };
    let exec_ms = val
        .get("execTime")
        .or_else(|| val.get("ts"))
        .and_then(|v| v.as_i64());
    let ts_iso = exec_ms
        .and_then(|ms| jiff::Timestamp::from_millisecond(ms).ok())
        .unwrap_or_else(jiff::Timestamp::now)
        .to_string();
    let today = local_date_str(tz);

    let mut guard = match store.lock() {
        Ok(g) => g,
        Err(p) => p.into_inner(),
    };
    let st = guard.entry(device_id.to_string()).or_default();
    if st.today_date.as_deref() != Some(today.as_str()) {
        st.today_date = Some(today);
        st.today_feedings = 0;
        st.today_portions = 0;
    }
    st.today_feedings = st.today_feedings.saturating_add(1);
    st.today_portions = st.today_portions.saturating_add(portions);
    st.last_feed_time = Some(ts_iso);
    true
}

fn publish_ha_feeding_stats(
    ha_client: &LoggedClient,
    config: &Args,
    store: &DeviceStore,
    device_id: &str,
) {
    let today = local_date_str(&config.timezone);
    let snapshot = {
        let mut guard = match store.lock() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        if let Some(st) = guard.get_mut(device_id) {
            if st.today_date.as_deref() != Some(today.as_str()) {
                st.today_date = Some(today);
                st.today_feedings = 0;
                st.today_portions = 0;
            }
            Some((st.today_feedings, st.today_portions, st.last_feed_time.clone()))
        } else {
            None
        }
    };
    let Some((feedings, portions, last_feed)) = snapshot else {
        return;
    };
    let stat_base = format!("{}/{}/stat", config.bridge_prefix, device_id);
    log_publish(
        ha_client.publish(
            format!("{stat_base}/today_feedings"),
            QoS::AtLeastOnce,
            true,
            feedings.to_string(),
        ),
        "ha stat today_feedings",
    );
    log_publish(
        ha_client.publish(
            format!("{stat_base}/today_portions"),
            QoS::AtLeastOnce,
            true,
            portions.to_string(),
        ),
        "ha stat today_portions",
    );
    if let Some(ts) = last_feed {
        log_publish(
            ha_client.publish(
                format!("{stat_base}/last_feed_time"),
                QoS::AtLeastOnce,
                true,
                ts,
            ),
            "ha stat last_feed_time",
        );
    }
}

fn manual_feed_payload(_device_id: &str, portions: u32) -> Vec<u8> {
    let ts = now_ms();
    let payload = json!({
        "cmd": "MANUAL_FEEDING_SERVICE",
        "ts": ts,
        "msgId": server_msg_id(),
        "grainNum": portions.clamp(1, 12)
    });
    payload.to_string().into_bytes()
}

fn parse_attr_push_event(payload: &[u8]) -> Option<HashMap<String, Value>> {
    let payload = std::str::from_utf8(payload).ok()?;
    let json: Value = serde_json::from_str(payload).ok()?;
    let cmd = json.get("cmd")?.as_str()?;
    if cmd != "ATTR_PUSH_EVENT" && cmd != "ATTR_GET_SERVICE" {
        return None;
    }
    let obj = json.as_object()?;
    let mut attrs = HashMap::new();
    for (key, value) in obj {
        if key == "cmd" || key == "msgId" || key == "ts" {
            continue;
        }
        attrs.insert(key.to_string(), value.clone());
    }
    Some(attrs)
}

fn build_ntp_sync_if_needed(
    config: &Args,
    base: &str,
    payload: &[u8],
    now_ms: u64,
) -> Option<(String, Vec<u8>)> {
    let payload = std::str::from_utf8(payload).ok()?;
    let json: Value = serde_json::from_str(payload).ok()?;
    let device_ts = json.get("ts")?.as_i64()?;
    let now = now_ms as i64;
    let drift = (now - device_ts).abs() as u64;
    if drift < config.ntp_sync_threshold_ms {
        return None;
    }

    let ntp = json!({
        "cmd": "NTP_SYNC",
        "msgId": server_msg_id(),
        "ts": now,
        "timezone": offset_hours_at(&config.timezone, now),
    });
    let topic = format!("{}/ntp/sub", base);
    let payload = ntp.to_string().into_bytes();
    Some((topic, payload))
}

fn default_attr_keys() -> HashSet<String> {
    let keys = [
        "surplusGrain",
        "grainOutletState",
        "electricQuantity",
        "powerType",
        "batteryState",
        "wifiRssi",
    ];

    keys.iter().map(|key| (*key).to_string()).collect()
}

struct AttrMeta {
    unit: Option<&'static str>,
    device_class: Option<&'static str>,
    state_class: Option<&'static str>,
    icon: Option<&'static str>,
}

fn attr_metadata(key: &str) -> Option<AttrMeta> {
    match key {
        "surplusGrain" => Some(AttrMeta {
            unit: None,
            device_class: None,
            state_class: None,
            icon: Some("mdi:grain"),
        }),
        "grainOutletState" => Some(AttrMeta {
            unit: None,
            device_class: None,
            state_class: None,
            icon: Some("mdi:door"),
        }),
        "electricQuantity" => Some(AttrMeta {
            unit: Some("%"),
            device_class: Some("battery"),
            state_class: Some("measurement"),
            icon: None,
        }),
        "powerType" => Some(AttrMeta {
            unit: None,
            device_class: None,
            state_class: None,
            icon: Some("mdi:power-plug"),
        }),
        "batteryState" => Some(AttrMeta {
            unit: None,
            device_class: None,
            state_class: None,
            icon: Some("mdi:battery"),
        }),
        "wifiRssi" => Some(AttrMeta {
            unit: Some("dBm"),
            device_class: Some("signal_strength"),
            state_class: Some("measurement"),
            icon: None,
        }),
        "volume" => Some(AttrMeta {
            unit: Some("%"),
            device_class: None,
            state_class: None,
            icon: Some("mdi:volume-high"),
        }),
        "softwareVersion" | "hardwareVersion" => Some(AttrMeta {
            unit: None,
            device_class: None,
            state_class: None,
            icon: Some("mdi:chip"),
        }),
        _ => None,
    }
}

fn attr_allowed(key: &str) -> bool {
    matches!(
        key,
        "surplusGrain"
            | "grainOutletState"
            | "electricQuantity"
            | "powerType"
            | "batteryState"
            | "wifiRssi"
            | "volume"
            | "enableAudio"
            | "lightSwitch"
            | "disableHardwareButton"
            | "softwareVersion"
            | "hardwareVersion"
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn extracts_plaf103_and_plaf203_topic_info() {
        let i103 = extract_topic_info("dl/PLAF103/AF0100001/device/event/post").unwrap();
        assert_eq!(i103.model, "PLAF103");
        assert_eq!(i103.topic_prefix, "dl/PLAF103");
        assert_eq!(i103.device_id, "AF0100001");
        assert_eq!(i103.base, "dl/PLAF103/AF0100001/device");

        let i203 = extract_topic_info("dl/PLAF203/AF0300002/device/service/post").unwrap();
        assert_eq!(i203.model, "PLAF203");
        assert_eq!(i203.topic_prefix, "dl/PLAF203");
        assert_eq!(i203.device_id, "AF0300002");
    }

    #[test]
    fn manual_feed_uses_correct_cmd_and_clamps_portions() {
        let bytes = manual_feed_payload("AF0100001", 3);
        let v: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(v["cmd"], "MANUAL_FEEDING_SERVICE");
        assert_eq!(v["grainNum"], 3);

        let bytes_hi = manual_feed_payload("AF0100001", 99);
        let v_hi: Value = serde_json::from_slice(&bytes_hi).unwrap();
        assert_eq!(v_hi["grainNum"], 12);
    }

    #[test]
    fn preserves_audio_url_from_attr_push() {
        let store: DeviceStore = Arc::new(Mutex::new(HashMap::new()));
        ensure_device_with_topic(&store, "AF0100001", Some("dl/PLAF103"), Some("PLAF103"), 1000);
        let mut attrs = HashMap::new();
        attrs.insert(
            "audioUrl".to_string(),
            json!("https://dl-oss-prod.s3.amazonaws.com/family.aac"),
        );
        attrs.insert("volume".to_string(), json!(80));
        let discovered = update_device_settings_from_attrs(&store, "AF0100001", &attrs);
        assert_eq!(
            discovered.as_deref(),
            Some("https://dl-oss-prod.s3.amazonaws.com/family.aac")
        );
        // Second identical report does not re-trigger backup.
        assert!(update_device_settings_from_attrs(&store, "AF0100001", &attrs).is_none());
        let guard = store.lock().unwrap();
        assert_eq!(
            guard["AF0100001"].audio_url.as_deref(),
            Some("https://dl-oss-prod.s3.amazonaws.com/family.aac")
        );
        assert_eq!(guard["AF0100001"].volume, Some(80));
    }
}
