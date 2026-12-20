# catbro-server (Local Petlibro Feeder & Camera Bridge)

> **Reference / As-Is Repository:** Enables Petlibro Granary feeders (`PLAF103`, `PLAF203`) to work (mostly) locally with Home Assistant, Mosquitto, and Frigate. Issues and pull requests are not actively monitored.

## Upstream Credits

- Built on **[bobobo1618/catbro-server](https://github.com/bobobo1618/catbro-server)** (Rust Petlibro MQTT bridge + embedded go2rtc).
- Embeds a vendored, patched copy of **[AlexxIT/go2rtc](https://github.com/AlexxIT/go2rtc)** (MIT License) with `pkg/petlibro` from **[bobobo1618/go2rtc](https://github.com/bobobo1618/go2rtc)**.

## What This Fork Adds & Fixes

### 1. Multi-Model MQTT + Home Assistant Integration (`src/main.rs`)
- Supports both **`dl/PLAF103`** (Granary Smart Feeder, plaintext MQTT `1883`) and **`dl/PLAF203`** topic prefixes simultaneously.
- Fixed manual feed (`MANUAL_FEEDING_SERVICE` on `/device/service/sub`, configurable portions `1–12`).
- Retained MQTT states for feeder attributes (`surplusGrain`, `grainOutletState`, etc.) and `event` so entities survive Home Assistant restarts.
- Persistent daily feeding counters (`today_feedings`, `today_portions`, `last_feed_time`) tracked from `GRAIN_OUTPUT_EVENT` (`GRAIN_END`) and reset at midnight in `--timezone`.

### 2. Local Voice Clip Server & Cloud Clip Backup (`src/audio.rs`)
- Lightweight HTTP server (`--audio-listen 0.0.0.0:8088`) with a small web UI for uploading/managing voice clips, auto-transcoding to 44.1 kHz stereo ADTS AAC via `ffmpeg`.
- Automatically downloads and backs up a feeder's existing cloud `audioUrl` on first `ATTR_PUSH_EVENT` (`backup_<device_id>.aac`, protected from API deletion).

### 3. Built-In Local TUTK Master/Registration Mock (`src/tutk_mock.rs`)
- Answers the camera's Kalay/TUTK registration handshake (`UDP/10240`) 100% locally (`0x1007 → 0x1008`, `0x8003 → 0x8004`, `0x0120 → 0x0121`, `0x0122 → 0x0123`) using the Luffy/Charlie cipher.
- Eliminates the ~104-second TUTK daemon restart loop and ~55-minute camera firmware lockup when WAN TUTK ports (`10240`, `21047`, `443`, `80`) are blocked by a firewall.

### 4. `go2rtc/pkg/petlibro` Camera Stream Fixes (`go2rtc/pkg/petlibro/`)
- **`b1 & 0x08` 8-byte extended header handling (`assembler.go`):** Fixes ~10% false video/audio fragment loss (including IDR fragment 0 containing SPS/PPS) that caused green/garbled frames and `forceDrain` stalls.
- **`FRAMEINFO_t.onlineNum` trailer fix (`assembler.go`):** Adds `?quality=any` and accepts any `onlineNum >= 1` instead of treating `onlineNum` as a stream ID.
- **Monotonic wall-clock-anchored PTS (`client.go`, `assembler.go`):** Prevents RTP timestamps from resetting to `0` across reconnects (`Non-monotonic DTS` in Frigate/MSE).
- **3-second dead-stream watchdog (`recv.go`):** Quickly recovers stale UDP sessions.
- **Clean `IPCAM_STOP` (`0x02FF`) + `AUDIO_DISABLE` (`0x0301`) teardown (`client.go`, `templates.go`)** on `Close()`.
- **2-second audio probe fallback (`producer.go`)** and **250 ms `LAN_SEARCH3` timeout (`handshake.go`)**.

## Quick Start

### Build
```bash
docker build -t catbro-server:local .
```
Or build the binary directly (requires Rust + Go + `ffmpeg`):
```bash
cargo build --release
```

### Configure & Run
1. Edit [`deploy/go2rtc.yaml`](deploy/go2rtc.yaml) with your camera's LAN IP and 20-character TUTK UID.
2. Edit [`deploy/docker-compose.yml`](deploy/docker-compose.yml) with your Docker host LAN IP (`--audio-base-url`, `--tutk-mock-ip`), subnets, and `--timezone`.
3. Recommended host sysctl for UDP receive buffers:
   ```bash
   sudo sysctl -w net.core.rmem_max=4194304
   ```
4. Start the container:
   ```bash
   docker compose -f deploy/docker-compose.yml up -d
   ```

### Firewall / Router Rules Reference
| Direction | Port | Action | Purpose |
|---|---|---|---|
| Feeders → Any | `TCP/1883` | DNAT → Docker host `:1883` | Redirect plaintext MQTT (PLAF103 / pre-TLS PLAF203) to local Mosquitto |
| Feeders → Any | `UDP/123` | DNAT → local NTP | Keep feeder clocks accurate offline |
| PLAF203 → Any | `UDP/10240` | DNAT → Docker host `:10240` | Feed built-in local TUTK mock (`--tutk-mock-listen`) |
| Docker host → PLAF203 | `UDP/32761` | Allow (+ MASQ if cross-VLAN) | Direct LAN H.264 + AAC camera stream |
| PLAF103 → Docker host | `TCP/8088` | Allow | Local voice clip downloads |
| Feeders → WAN | All other | Drop | Block cloud video/TUTK/HTTP/HTTPS uploads |

## PLAF203 Firmware `v3.1.59` & Cloud Controller Limitation

While the **PLAF103** (`v1.1.15`) runs **100% offline** (0 WAN ports open), newer **PLAF203** firmware (`v3.1.59`) still requires a single outbound cloud connection (`TCP/8883`) for feeding control and Wi-Fi stability:

### Why `TCP/8883` is still required on `v3.1.59`
1. **Pinned MQTTS with no plaintext fallback:** Unlike PLAF103 (`v1.1.15`, plain `TCP/1883`) or the Petlibro Luma (`PLLB001`, which falls back to `TCP/1883` when `TCP/8883` is rejected — see [`mkshb/petlibro-mqtt`](https://github.com/mkshb/petlibro-mqtt) and [this `petlibro-local` issue #20 comment](https://github.com/smcneece/petlibro-local/issues/20#issuecomment-7656502361)), PLAF203 `v3.1.59` strictly enforces TLS on `TCP/8883` pinned to `CN=PetlibroCA`. Self-signed local brokers are rejected with `tlsv1 alert unknown ca`, and rejecting `TCP/8883` (even with all other WAN ports temporarily open, replicating the Luma setup) does **not** trigger a `TCP/1883` fallback.
2. **MQTT-gated Wi-Fi watchdog:** When `TCP/8883` cannot establish an authenticated session with Petlibro's broker, `v3.1.59` treats Wi-Fi as dead and cycles/disconnects Wi-Fi every ~60 seconds (local NTP and ICMP responses do not satisfy this watchdog).
3. **Feeding is MQTT-only:** The local TUTK protocol (`UDP/32761`) only exposes video/audio streaming; dispensing food and schedules are strictly MQTT commands.

### What stays 100% local vs. what uses the cloud
- **100% local (zero WAN):** Live H.264 video + AAC audio (`UDP/32761`), TUTK P2P registration/keepalive (`UDP/10240` mock), NTP (`UDP/123`), and all Frigate recording/detection. All cloud video, TUTK relay (`21047`), HTTP (`80`), and HTTPS/S3 upload (`443`) traffic remains blocked.
- **Cloud-dependent (`TCP/8883` only):** Lightweight MQTT telemetry/control (~300 B/s) to Petlibro's EMQX broker, keeping Wi-Fi stable and allowing feeding control from Home Assistant via [`jjjonesjr33/petlibro`](https://github.com/jjjonesjr33/petlibro).

### Path to 100% Zero-WAN on PLAF203 `v3.1.59`
Eliminating `TCP/8883` on `v3.1.59` requires either:
- **Hardware access (`GK7205` SoC):** Opening the base to access the 3.3V UART pads (`115200 8N1`) or dumping the 16 MB SPI NOR flash (3.3V-safe programmer + `flashrom`), then replacing the pinned `PetlibroCA` certificate in the SquashFS rootfs with a local CA so `v3.1.59` connects over TLS to a local broker bridged into `catbro-server`.
- **Firmware rollback:** Obtaining a pre-TLS firmware build (e.g., `v3.0.x`) that speaks plaintext `TCP/1883`.
