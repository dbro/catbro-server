use log::{debug, info, warn};
use std::net::{Ipv4Addr, SocketAddr, UdpSocket};
use std::thread;

const CHARLIE: &[u8; 32] = b"Charlie is the designer of P2P!!";
const SWAP16: [usize; 16] = [11, 9, 8, 15, 13, 10, 12, 14, 2, 1, 5, 0, 6, 4, 7, 3];
const INV_SWAP16: [usize; 16] = [11, 9, 8, 15, 13, 10, 12, 14, 2, 1, 5, 0, 6, 4, 7, 3];

// Exact 142-byte TUTK Kalay v0x1d 0x1008 master response template.
// Offsets patched per request:
//   0x10..0x24: 20-byte device UID
//   0x36..0x38: client UDP source port (big-endian)
//   0x38..0x3c: client IPv4 address
//   0x4c, 0x5c, 0x6c: three 16-byte sockaddr_in entries (port BE at +2, IPv4 at +4)
const RESP_1008_TMPL: [u8; 142] = [
    0x04, 0x02, 0x1d, 0x00, 0x7e, 0x00, 0x00, 0x00, 0x08, 0x10, 0x83, 0x00, 0x00, 0x00, 0x00, 0x00,
    0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
    0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
    0x00, 0x00, 0x00, 0x00, 0x02, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
    0x00, 0x00, 0x00, 0x00, 0x05, 0x00, 0x03, 0x00, 0x02, 0x00, 0x30, 0x00, 0x02, 0x00, 0x27, 0x11,
    0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x02, 0x00, 0x27, 0x11,
    0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x02, 0x00, 0x27, 0x11,
    0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x03, 0x00, 0x04, 0x00,
    0x30, 0x00, 0x00, 0x00, 0x01, 0x00, 0x06, 0x00, 0x02, 0xa3, 0x01, 0x00, 0x05, 0x00,
];

fn swap_rem(slice: &mut [u8]) {
    match slice.len() {
        2 => slice.swap(0, 1),
        4 => {
            let s = [slice[2], slice[3], slice[0], slice[1]];
            slice.copy_from_slice(&s);
        }
        8 => {
            let s = [
                slice[7], slice[4], slice[3], slice[2], slice[1], slice[6], slice[5], slice[0],
            ];
            slice.copy_from_slice(&s);
        }
        _ => {}
    }
}

pub fn dec_partial(src: &[u8]) -> Vec<u8> {
    let mut out = vec![0u8; src.len()];
    let mut off = 0usize;
    while src.len() - off >= 16 {
        let mut tmp = [0u8; 16];
        for i in (0..16).step_by(4) {
            let x = u32::from_le_bytes(src[off + i..off + i + 4].try_into().unwrap());
            tmp[i..i + 4].copy_from_slice(&x.rotate_left((i + 3) as u32).to_le_bytes());
        }
        let mut t2 = [0u8; 16];
        for i in 0..16 {
            t2[i] = tmp[SWAP16[i]] ^ CHARLIE[i];
        }
        for i in (0..16).step_by(4) {
            let x = u32::from_le_bytes(t2[i..i + 4].try_into().unwrap());
            out[off + i..off + i + 4].copy_from_slice(&x.rotate_left((i + 1) as u32).to_le_bytes());
        }
        off += 16;
    }
    let rem = src.len() - off;
    if rem > 0 {
        let mut tail = src[off..].to_vec();
        swap_rem(&mut tail);
        for i in 0..rem {
            out[off + i] = tail[i] ^ CHARLIE[i];
        }
    }
    out
}

pub fn enc_partial(src: &[u8]) -> Vec<u8> {
    let mut out = vec![0u8; src.len()];
    let mut off = 0usize;
    while src.len() - off >= 16 {
        let mut tmp = [0u8; 16];
        for i in (0..16).step_by(4) {
            let x = u32::from_le_bytes(src[off + i..off + i + 4].try_into().unwrap());
            tmp[i..i + 4].copy_from_slice(&x.rotate_right((i + 1) as u32).to_le_bytes());
        }
        let mut t2 = [0u8; 16];
        for i in 0..16 {
            t2[i] = tmp[i] ^ CHARLIE[i];
        }
        let mut sw = [0u8; 16];
        for i in 0..16 {
            sw[i] = t2[INV_SWAP16[i]];
        }
        for i in (0..16).step_by(4) {
            let x = u32::from_le_bytes(sw[i..i + 4].try_into().unwrap());
            out[off + i..off + i + 4]
                .copy_from_slice(&x.rotate_right((i + 3) as u32).to_le_bytes());
        }
        off += 16;
    }
    let rem = src.len() - off;
    if rem > 0 {
        let mut tail = vec![0u8; rem];
        for i in 0..rem {
            tail[i] = src[off + i] ^ CHARLIE[i];
        }
        swap_rem(&mut tail);
        out[off..].copy_from_slice(&tail);
    }
    out
}

fn make_1008(
    client_ip: Ipv4Addr,
    client_port: u16,
    uid: &[u8],
    target_ip: Ipv4Addr,
    target_port: u16,
) -> Vec<u8> {
    let mut r = RESP_1008_TMPL.to_vec();
    if uid.len() == 20 {
        r[0x10..0x24].copy_from_slice(uid);
    }
    r[0x36..0x38].copy_from_slice(&client_port.to_be_bytes());
    r[0x38..0x3c].copy_from_slice(&client_ip.octets());
    for off in [0x4cusize, 0x5c, 0x6c] {
        r[off + 2..off + 4].copy_from_slice(&target_port.to_be_bytes());
        r[off + 4..off + 8].copy_from_slice(&target_ip.octets());
    }
    r
}

fn make_8004(client_ip: Ipv4Addr, client_port: u16, req_tail: &[u8]) -> Vec<u8> {
    let mut r = vec![0u8; 40];
    r[0..4].copy_from_slice(&[0x04, 0x02, 0x1d, 0x00]);
    r[4..6].copy_from_slice(&24u16.to_le_bytes());
    r[8..10].copy_from_slice(&0x8004u16.to_le_bytes());
    r[10..12].copy_from_slice(&0x004fu16.to_le_bytes());
    r[16..18].copy_from_slice(&2u16.to_le_bytes());
    r[18..20].copy_from_slice(&client_port.to_be_bytes());
    r[20..24].copy_from_slice(&client_ip.octets());
    r[32..40].copy_from_slice(&req_tail[..8]);
    r
}

fn make_0121(uid: &[u8], token4: &[u8]) -> Vec<u8> {
    let mut r = vec![0u8; 44];
    r[0..4].copy_from_slice(&[0x04, 0x02, 0x1d, 0x00]);
    r[4..6].copy_from_slice(&28u16.to_le_bytes());
    r[8..10].copy_from_slice(&0x0121u16.to_le_bytes());
    r[10..12].copy_from_slice(&0x0041u16.to_le_bytes());
    r[16..36].copy_from_slice(&uid[..20]);
    r[36..40].copy_from_slice(&3u32.to_le_bytes());
    r[40..44].copy_from_slice(&token4[..4]);
    r
}

fn make_0123(client_ip: Ipv4Addr, client_port: u16, uid: &[u8], token4: &[u8]) -> Vec<u8> {
    let mut r = vec![0u8; 56];
    r[0..4].copy_from_slice(&[0x04, 0x02, 0x1d, 0x00]);
    r[4..6].copy_from_slice(&40u16.to_le_bytes());
    r[8..10].copy_from_slice(&0x0123u16.to_le_bytes());
    r[10..12].copy_from_slice(&0x0041u16.to_le_bytes());
    r[16..36].copy_from_slice(&uid[..20]);
    r[36..38].copy_from_slice(&2u16.to_le_bytes());
    r[38..40].copy_from_slice(&client_port.to_be_bytes());
    r[40..44].copy_from_slice(&client_ip.octets());
    r[52..56].copy_from_slice(&token4[..4]);
    r
}

pub fn spawn(listen_addr: String, advertise_ip: Ipv4Addr) -> Result<(), String> {
    let sock = UdpSocket::bind(&listen_addr)
        .map_err(|e| format!("failed to bind TUTK mock UDP socket on {listen_addr}: {e}"))?;
    let advertise_port = sock
        .local_addr()
        .map_err(|e| format!("failed to read TUTK mock local addr: {e}"))?
        .port();
    info!(
        "local TUTK mock server listening on udp://{listen_addr} (advertising {advertise_ip}:{advertise_port})"
    );

    thread::Builder::new()
        .name("tutk-mock".to_string())
        .spawn(move || {
            let mut buf = [0u8; 4096];
            loop {
                let (n, addr) = match sock.recv_from(&mut buf) {
                    Ok(v) => v,
                    Err(err) => {
                        warn!("tutk-mock recv error: {err}");
                        continue;
                    }
                };
                let SocketAddr::V4(v4) = addr else {
                    continue;
                };
                let dec = dec_partial(&buf[..n]);
                if dec.len() < 16 {
                    continue;
                }
                let mt = u16::from_le_bytes([dec[8], dec[9]]);
                let reply = match mt {
                    0x1007 if dec.len() >= 0x24 => {
                        info!("tutk-mock: 0x1007 -> 0x1008 from {v4}");
                        Some(make_1008(
                            *v4.ip(),
                            v4.port(),
                            &dec[0x10..0x24],
                            advertise_ip,
                            advertise_port,
                        ))
                    }
                    0x8003 if dec.len() >= 24 => {
                        debug!("tutk-mock: 0x8003 -> 0x8004 from {v4}");
                        Some(make_8004(*v4.ip(), v4.port(), &dec[16..24]))
                    }
                    0x0120 if dec.len() >= 0x50 => {
                        info!("tutk-mock: 0x0120 -> 0x0121 (device registered) from {v4}");
                        Some(make_0121(&dec[0x10..0x24], &dec[0x4c..0x50]))
                    }
                    0x0122 if dec.len() >= 48 => {
                        debug!("tutk-mock: 0x0122 -> 0x0123 (keepalive) from {v4}");
                        Some(make_0123(
                            *v4.ip(),
                            v4.port(),
                            &dec[0x10..0x24],
                            &dec[44..48],
                        ))
                    }
                    _ => {
                        debug!("tutk-mock: ignoring mt=0x{mt:04x} len={} from {v4}", dec.len());
                        None
                    }
                };
                if let Some(plain) = reply {
                    let wire = enc_partial(&plain);
                    if let Err(err) = sock.send_to(&wire, addr) {
                        warn!("tutk-mock send error to {v4}: {err}");
                    }
                }
            }
        })
        .map_err(|e| format!("failed to spawn tutk-mock thread: {e}"))?;

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn crypto_roundtrip_all_sizes() {
        for len in [2usize, 4, 8, 16, 24, 40, 44, 54, 56, 128, 142] {
            let input: Vec<u8> = (0..len).map(|i| (i * 7 + 3) as u8).collect();
            let enc = enc_partial(&input);
            let dec = dec_partial(&enc);
            assert_eq!(dec, input, "roundtrip failed for len={len}");
        }
    }

    #[test]
    fn packet_lengths_match_wire_captures() {
        let uid = b"PLAF2030000000000000";
        let ip = Ipv4Addr::new(192, 168, 1, 50);
        let srv = Ipv4Addr::new(192, 168, 1, 10);
        assert_eq!(make_1008(ip, 12345, uid, srv, 10240).len(), 142);
        assert_eq!(make_8004(ip, 12345, &[1; 8]).len(), 40);
        assert_eq!(make_0121(uid, &[0x4c, 0x8d, 0x27, 0x6b]).len(), 44);
        assert_eq!(make_0123(ip, 12345, uid, &[0x4c, 0x8d, 0x27, 0x6b]).len(), 56);
    }
}
