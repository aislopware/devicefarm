//! Agent-side live media & interactive input handlers matching the hub wire framing in
//! `src/hub/streams.rs` and the `serve-sim` AVCC + tagged-JSON input protocol:
//!
//! - `StreamKind::Mjpeg`: emits `[u32 BE len][frame bytes]` binary WS messages.
//! - `StreamKind::Video`: emits `[u32 BE (1 + len)][u8 tag][payload]` `serve-sim` AVCC/seed-JPEG frames.
//! - `StreamKind::Input`: bidirectional `[u32 BE len][u8 tag][JSON]` messages (`0x83` admitted,
//!   `0x82` screen config, `0x03` touch, `0x04` button, `0x06` HID key, `0x07` orientation, `0x0b` scroll).

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use sha2::{Digest as _, Sha256};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::time::MissedTickBehavior;
use tokio_tungstenite::WebSocketStream;
use tokio_tungstenite::tungstenite::Message;

use super::runner::{CommandRunner, CommandSpec};
use crate::proto::{DeviceInfo, DriverKind, Platform};

/// `serve-sim` framed video stream tags.
pub const TAG_AVCC: u8 = 1;
pub const TAG_KEYFRAME: u8 = 2;
pub const TAG_DELTA: u8 = 3;
pub const TAG_SEED_JPEG: u8 = 4;
pub const TAG_END: u8 = 7;

/// `serve-sim` interactive input protocol tags (client -> server and server -> client).
pub const INPUT_TOUCH: u8 = 0x03;
pub const INPUT_BUTTON: u8 = 0x04;
pub const INPUT_KEY: u8 = 0x06;
pub const INPUT_ORIENTATION: u8 = 0x07;
pub const INPUT_SCROLL: u8 = 0x0b;
pub const SERVER_SCREEN_CONFIG: u8 = 0x82;
pub const SERVER_ADMITTED: u8 = 0x83;
pub const SERVER_RESPONSE: u8 = 0x90;

const MAX_INPUT_FRAME_BYTES: usize = 64 * 1024;
const MAX_WIRE_FRAME_BYTES: usize = 16 << 20;
/// Maximum byte length emitted by agent log capture (`1 MiB`).
pub const MAX_LOGS_BYTES: usize = 1 << 20;
const FRAME_INTERVAL: Duration = Duration::from_millis(200);
/// Maximum interval between emitted stream frames when the display is unchanged.
///
/// Well inside Onicode's 15 s `FIRST_FRAME_TIMEOUT_MS` read watchdog while avoiding
/// flooding the link with repeated multi-megabyte identical captures on idle screens.
pub const STREAM_KEEPALIVE_INTERVAL: Duration = Duration::from_secs(5);

/// USB HID keyboard usage codes for LeftShift (`0xe1`) and RightShift (`0xe5`).
pub const HID_LEFT_SHIFT: u8 = 0xe1;
pub const HID_RIGHT_SHIFT: u8 = 0xe5;

/// Tracks the previous frame's SHA-256 digest and last transmit time so consecutive
/// byte-identical captures are suppressed while still emitting periodic keepalive frames.
#[derive(Debug)]
pub struct FrameDeduper {
    keepalive: Duration,
    last_hash: Option<[u8; 32]>,
    last_sent: Option<tokio::time::Instant>,
}

impl FrameDeduper {
    pub fn new(keepalive: Duration) -> Self {
        Self {
            keepalive,
            last_hash: None,
            last_sent: None,
        }
    }

    /// Returns `true` if `frame` should be sent (first frame, content changed, or keepalive due).
    pub fn should_send(&mut self, frame: &[u8], now: tokio::time::Instant) -> bool {
        let hash: [u8; 32] = Sha256::digest(frame).into();
        let changed = self.last_hash != Some(hash);
        let keepalive_due = self
            .last_sent
            .is_none_or(|t| now.saturating_duration_since(t) >= self.keepalive);
        if changed || keepalive_due {
            self.last_hash = Some(hash);
            self.last_sent = Some(now);
            true
        } else {
            false
        }
    }
}

/// Returns `true` when interactive `serve-sim` input forwarding is unavailable for `device`.
///
/// Direct iOS touch/key/HID forwarding is not yet bridged on any iOS driver, so all iOS devices
/// advertise `inputUnavailable: true` rather than silently dropping frames.
pub fn is_input_unavailable(device: &DeviceInfo) -> bool {
    device.platform == Platform::Ios
        || matches!(
            device.driver,
            Some(DriverKind::IosPhysical | DriverKind::IosSimulator | DriverKind::Vphone)
        )
}

/// Filter `raw` log text case-insensitively by `filter`, keep the last `lines` matching lines,
/// and cap the UTF-8 output cleanly to `max_bytes` (preserving the newest trailing output).
pub fn filter_and_cap_logs(raw: &str, lines: u32, filter: Option<&str>, max_bytes: usize) -> String {
    if lines == 0 || max_bytes == 0 || raw.is_empty() {
        return String::new();
    }
    let needle = filter.map(str::trim).filter(|s| !s.is_empty()).map(str::to_lowercase);

    let mut matched: Vec<&str> = raw
        .lines()
        .filter(|line| match &needle {
            Some(pat) => line.to_lowercase().contains(pat),
            None => true,
        })
        .collect();

    let limit = lines as usize;
    if matched.len() > limit {
        matched.drain(..matched.len() - limit);
    }
    if matched.is_empty() {
        return String::new();
    }

    let mut kept: Vec<&str> = Vec::new();
    let mut total = 0usize;
    for line in matched.into_iter().rev() {
        let needed = line.len() + 1; // line + '\n'
        if total + needed <= max_bytes {
            kept.push(line);
            total += needed;
        } else if kept.is_empty() {
            // Single trailing line exceeds max_bytes: keep its valid UTF-8 suffix.
            let mut start = line.len().saturating_sub(max_bytes);
            while start < line.len() && !line.is_char_boundary(start) {
                start += 1;
            }
            return line[start..].to_string();
        } else {
            break;
        }
    }
    kept.reverse();
    let mut out = String::with_capacity(total);
    for line in kept {
        out.push_str(line);
        out.push('\n');
    }
    out
}

/// Length-prefix a payload with a big-endian `u32` byte count (`[u32 BE len][payload]`).
pub fn encode_len_prefixed(payload: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(4 + payload.len());
    out.extend_from_slice(&(payload.len() as u32).to_be_bytes());
    out.extend_from_slice(payload);
    out
}

/// Extract one `[u32 BE len][payload]` frame from the front of `buf`, draining consumed bytes.
pub fn take_len_prefixed(buf: &mut Vec<u8>) -> Option<Vec<u8>> {
    if buf.len() < 4 {
        return None;
    }
    let len = u32::from_be_bytes([buf[0], buf[1], buf[2], buf[3]]) as usize;
    if len > MAX_WIRE_FRAME_BYTES || buf.len() < 4 + len {
        return None;
    }
    let frame = buf[4..4 + len].to_vec();
    buf.drain(..4 + len);
    Some(frame)
}

/// Encode one `serve-sim` video frame: `[u32 BE (1 + payload.len())][u8 tag][payload]`.
pub fn encode_video_frame(tag: u8, payload: &[u8]) -> Vec<u8> {
    let total = 1 + payload.len();
    let mut out = Vec::with_capacity(4 + total);
    out.extend_from_slice(&(total as u32).to_be_bytes());
    out.push(tag);
    out.extend_from_slice(payload);
    out
}

/// Decode one `serve-sim` video frame from `buf`, returning `(tag, payload_slice, total_consumed)`.
pub fn decode_video_frame(buf: &[u8]) -> Option<(u8, &[u8], usize)> {
    if buf.len() < 5 {
        return None;
    }
    let total = u32::from_be_bytes([buf[0], buf[1], buf[2], buf[3]]) as usize;
    if total == 0 || total > MAX_WIRE_FRAME_BYTES || buf.len() < 4 + total {
        return None;
    }
    let tag = buf[4];
    let payload = &buf[5..4 + total];
    Some((tag, payload, 4 + total))
}

/// Encode a server-to-client `serve-sim` input message (`[u8 tag][UTF-8 JSON]`).
pub fn encode_server_frame(tag: u8, payload: &Value) -> Vec<u8> {
    let text = payload.to_string();
    let mut out = Vec::with_capacity(1 + text.len());
    out.push(tag);
    out.extend_from_slice(text.as_bytes());
    out
}

/// Parsed client-to-server `serve-sim` input event.
#[derive(Clone, Debug, PartialEq)]
pub enum InputEvent {
    Touch { kind: String, x: f64, y: f64 },
    Button(String),
    Key { down: bool, usage: u8 },
    Orientation(String),
    Scroll { x: f64, y: f64, dx: f64, dy: f64 },
}

fn valid_unit_coord(v: f64) -> bool {
    v.is_finite() && (0.0..=1.0).contains(&v)
}

/// Parse and validate one `serve-sim` binary input frame (`[u8 tag][UTF-8 JSON]`).
///
/// Drops oversized (>64 KiB), malformed JSON, out-of-range coordinates, or unknown tags cleanly.
pub fn parse_input_frame(frame: &[u8]) -> Option<InputEvent> {
    if frame.is_empty() || frame.len() > MAX_INPUT_FRAME_BYTES {
        return None;
    }
    let tag = frame[0];
    let val: Value = serde_json::from_slice(&frame[1..]).ok()?;
    let obj = val.as_object()?;
    match tag {
        INPUT_TOUCH => {
            let kind = obj.get("type").and_then(Value::as_str)?;
            if !matches!(kind, "begin" | "move" | "end") {
                return None;
            }
            let x = obj.get("x").and_then(Value::as_f64)?;
            let y = obj.get("y").and_then(Value::as_f64)?;
            if !valid_unit_coord(x) || !valid_unit_coord(y) {
                return None;
            }
            Some(InputEvent::Touch {
                kind: kind.to_string(),
                x,
                y,
            })
        }
        INPUT_BUTTON => {
            let btn = obj.get("button").or_else(|| obj.get("type")).and_then(Value::as_str)?;
            if !matches!(btn, "home" | "app_switcher" | "lock" | "back") {
                return None;
            }
            Some(InputEvent::Button(btn.to_string()))
        }
        INPUT_KEY => {
            let kind = obj.get("type").and_then(Value::as_str)?;
            let down = match kind {
                "down" => true,
                "up" => false,
                _ => return None,
            };
            let usage_u64 = obj.get("usage").and_then(Value::as_u64)?;
            let usage = u8::try_from(usage_u64).ok()?;
            Some(InputEvent::Key { down, usage })
        }
        INPUT_ORIENTATION => {
            let ori = obj.get("orientation").and_then(Value::as_str)?;
            if !matches!(
                ori,
                "portrait" | "portrait_upside_down" | "landscape_left" | "landscape_right"
            ) {
                return None;
            }
            Some(InputEvent::Orientation(ori.to_string()))
        }
        INPUT_SCROLL => {
            let x = obj.get("x").and_then(Value::as_f64).unwrap_or(0.5);
            let y = obj.get("y").and_then(Value::as_f64).unwrap_or(0.5);
            let dx = obj.get("dx").and_then(Value::as_f64).unwrap_or(0.0);
            let dy = obj.get("dy").and_then(Value::as_f64).unwrap_or(0.0);
            if !valid_unit_coord(x) || !valid_unit_coord(y) || !dx.is_finite() || !dy.is_finite() {
                return None;
            }
            Some(InputEvent::Scroll { x, y, dx, dy })
        }
        _ => None,
    }
}

/// Map a USB HID keyboard usage code (`0..=255`) to an Android `KEYCODE_*` name.
pub fn hid_usage_to_android_keycode(usage: u8) -> Option<&'static str> {
    match usage {
        4 => Some("KEYCODE_A"),
        5 => Some("KEYCODE_B"),
        6 => Some("KEYCODE_C"),
        7 => Some("KEYCODE_D"),
        8 => Some("KEYCODE_E"),
        9 => Some("KEYCODE_F"),
        10 => Some("KEYCODE_G"),
        11 => Some("KEYCODE_H"),
        12 => Some("KEYCODE_I"),
        13 => Some("KEYCODE_J"),
        14 => Some("KEYCODE_K"),
        15 => Some("KEYCODE_L"),
        16 => Some("KEYCODE_M"),
        17 => Some("KEYCODE_N"),
        18 => Some("KEYCODE_O"),
        19 => Some("KEYCODE_P"),
        20 => Some("KEYCODE_Q"),
        21 => Some("KEYCODE_R"),
        22 => Some("KEYCODE_S"),
        23 => Some("KEYCODE_T"),
        24 => Some("KEYCODE_U"),
        25 => Some("KEYCODE_V"),
        26 => Some("KEYCODE_W"),
        27 => Some("KEYCODE_X"),
        28 => Some("KEYCODE_Y"),
        29 => Some("KEYCODE_Z"),
        30 => Some("KEYCODE_1"),
        31 => Some("KEYCODE_2"),
        32 => Some("KEYCODE_3"),
        33 => Some("KEYCODE_4"),
        34 => Some("KEYCODE_5"),
        35 => Some("KEYCODE_6"),
        36 => Some("KEYCODE_7"),
        37 => Some("KEYCODE_8"),
        38 => Some("KEYCODE_9"),
        39 => Some("KEYCODE_0"),
        40 => Some("KEYCODE_ENTER"),
        41 => Some("KEYCODE_ESCAPE"),
        42 => Some("KEYCODE_DEL"),
        43 => Some("KEYCODE_TAB"),
        44 => Some("KEYCODE_SPACE"),
        45 => Some("KEYCODE_MINUS"),
        46 => Some("KEYCODE_EQUALS"),
        47 => Some("KEYCODE_LEFT_BRACKET"),
        48 => Some("KEYCODE_RIGHT_BRACKET"),
        49 => Some("KEYCODE_BACKSLASH"),
        51 => Some("KEYCODE_SEMICOLON"),
        52 => Some("KEYCODE_APOSTROPHE"),
        53 => Some("KEYCODE_GRAVE"),
        54 => Some("KEYCODE_COMMA"),
        55 => Some("KEYCODE_PERIOD"),
        56 => Some("KEYCODE_SLASH"),
        74 => Some("KEYCODE_MOVE_HOME"),
        75 => Some("KEYCODE_PAGE_UP"),
        76 => Some("KEYCODE_FORWARD_DEL"),
        77 => Some("KEYCODE_MOVE_END"),
        78 => Some("KEYCODE_PAGE_DOWN"),
        79 => Some("KEYCODE_DPAD_RIGHT"),
        80 => Some("KEYCODE_DPAD_LEFT"),
        81 => Some("KEYCODE_DPAD_DOWN"),
        82 => Some("KEYCODE_DPAD_UP"),
        _ => None,
    }
}

/// Map a USB HID keyboard usage code (`0..=255`) to its US-QWERTY shifted character.
pub fn hid_usage_to_shifted_char(usage: u8) -> Option<char> {
    match usage {
        4..=29 => Some((b'A' + (usage - 4)) as char),
        30 => Some('!'),
        31 => Some('@'),
        32 => Some('#'),
        33 => Some('$'),
        34 => Some('%'),
        35 => Some('^'),
        36 => Some('&'),
        37 => Some('*'),
        38 => Some('('),
        39 => Some(')'),
        45 => Some('_'),
        46 => Some('+'),
        47 => Some('{'),
        48 => Some('}'),
        49 => Some('|'),
        51 => Some(':'),
        52 => Some('"'),
        53 => Some('~'),
        54 => Some('<'),
        55 => Some('>'),
        56 => Some('?'),
        _ => None,
    }
}

/// Parse pixel `(width, height)` from a PNG IHDR chunk or JPEG SOF marker segment.
pub fn parse_image_dimensions(bytes: &[u8]) -> Option<(u32, u32)> {
    const PNG_MAGIC: &[u8] = b"\x89PNG\r\n\x1a\n";
    if bytes.len() >= 24 && bytes.starts_with(PNG_MAGIC) && &bytes[12..16] == b"IHDR" {
        let ihdr_len = u32::from_be_bytes([bytes[8], bytes[9], bytes[10], bytes[11]]);
        if ihdr_len >= 13 {
            let w = u32::from_be_bytes([bytes[16], bytes[17], bytes[18], bytes[19]]);
            let h = u32::from_be_bytes([bytes[20], bytes[21], bytes[22], bytes[23]]);
            return (w > 0 && h > 0).then_some((w, h));
        }
        return None;
    }

    if bytes.len() >= 4 && bytes[0] == 0xff && bytes[1] == 0xd8 {
        let mut i = 2usize;
        while i < bytes.len() {
            if bytes[i] != 0xff {
                return None;
            }
            while i < bytes.len() && bytes[i] == 0xff {
                i += 1;
            }
            if i >= bytes.len() {
                return None;
            }
            let marker = bytes[i];
            i += 1;
            if matches!(marker, 0x00 | 0x01 | 0xd0..=0xd8) {
                continue;
            }
            if matches!(marker, 0xd9 | 0xda) {
                return None;
            }
            if i + 2 > bytes.len() {
                return None;
            }
            let seg_len = usize::from(u16::from_be_bytes([bytes[i], bytes[i + 1]]));
            if seg_len < 2 || i + seg_len > bytes.len() {
                return None;
            }
            if matches!(marker, 0xc0..=0xc3 | 0xc5..=0xc7 | 0xc9..=0xcb | 0xcd..=0xcf) {
                if seg_len < 7 {
                    return None;
                }
                let h = u32::from(u16::from_be_bytes([bytes[i + 3], bytes[i + 4]]));
                let w = u32::from(u16::from_be_bytes([bytes[i + 5], bytes[i + 6]]));
                return (w > 0 && h > 0).then_some((w, h));
            }
            i += seg_len;
        }
    }
    None
}

/// Parse an explicit `"WxH"` resolution string from `device.props["screen"]` (e.g. `"1080x2400"`).
pub fn parse_screen_dimensions_from_prop(device: &DeviceInfo) -> Option<(u32, u32)> {
    let raw = device.props.get("screen")?;
    let (w, h) = raw.split_once('x').or_else(|| raw.split_once('X'))?;
    let w = w.trim().parse::<u32>().ok()?;
    let h = h.trim().parse::<u32>().ok()?;
    (w > 0 && h > 0).then_some((w, h))
}

/// Parse a `"WxH"` resolution string (e.g. `"1080x2400"` from `wm size`) or fall back to
/// platform and form-factor defaults.
pub fn parse_screen_dimensions(device: &DeviceInfo) -> (u32, u32) {
    if let Some(dims) = parse_screen_dimensions_from_prop(device) {
        return dims;
    }
    let is_tablet = device
        .class
        .as_deref()
        .is_some_and(|c| c.eq_ignore_ascii_case("tablet"))
        || device.model.to_ascii_lowercase().contains("ipad");
    match (device.platform, is_tablet) {
        (Platform::Ios, true) => (1024, 1366),
        (Platform::Ios, false) => (1179, 2556),
        (Platform::Android, true) => (1600, 2560),
        (Platform::Android, false) => (1080, 2400),
    }
}

/// Mutable state tracked across events on an Android interactive input session.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct AndroidInputState {
    pub touch_start: Option<(f64, f64)>,
    pub left_shift: bool,
    pub right_shift: bool,
}

impl AndroidInputState {
    /// Returns `true` while either left (`0xe1`) or right (`0xe5`) Shift is held.
    pub fn shift_held(&self) -> bool {
        self.left_shift || self.right_shift
    }
}

fn android_user_rotation(orientation: &str) -> Option<u8> {
    match orientation {
        "portrait" => Some(0),
        "landscape_left" => Some(1),
        "portrait_upside_down" => Some(2),
        "landscape_right" => Some(3),
        _ => None,
    }
}

/// Translate one [`InputEvent`] into an Android shell command, tracking touch drag and Shift state.
pub fn translate_android_input(
    event: &InputEvent,
    width: u32,
    height: u32,
    state: &mut AndroidInputState,
) -> Option<String> {
    let px = |u: f64, dim: u32| (u.clamp(0.0, 1.0) * f64::from(dim)).round() as u32;
    match event {
        InputEvent::Touch { kind, x, y } => match kind.as_str() {
            "begin" => {
                state.touch_start = Some((*x, *y));
                None
            }
            "end" => {
                let (sx, sy) = state.touch_start.take().unwrap_or((*x, *y));
                let (x1, y1) = (px(sx, width), px(sy, height));
                let (x2, y2) = (px(*x, width), px(*y, height));
                let dist_sq = (x2.abs_diff(x1)).saturating_pow(2) + (y2.abs_diff(y1)).saturating_pow(2);
                if dist_sq <= 100 {
                    Some(format!("input tap {x2} {y2}"))
                } else {
                    Some(format!("input swipe {x1} {y1} {x2} {y2} 150"))
                }
            }
            _ => None,
        },
        InputEvent::Button(btn) => match btn.as_str() {
            "home" => Some("input keyevent KEYCODE_HOME".into()),
            "back" => Some("input keyevent KEYCODE_BACK".into()),
            "app_switcher" => Some("input keyevent KEYCODE_APP_SWITCH".into()),
            "lock" => Some("input keyevent KEYCODE_POWER".into()),
            _ => None,
        },
        InputEvent::Key { down, usage } => {
            if *usage == HID_LEFT_SHIFT {
                state.left_shift = *down;
                return None;
            }
            if *usage == HID_RIGHT_SHIFT {
                state.right_shift = *down;
                return None;
            }
            if !*down {
                return None;
            }
            if state.shift_held()
                && let Some(ch) = hid_usage_to_shifted_char(*usage)
            {
                return Some(format!("input text '{ch}'"));
            }
            let kc = hid_usage_to_android_keycode(*usage)?;
            Some(format!("input keyevent {kc}"))
        }
        InputEvent::Orientation(ori) => {
            let rot = android_user_rotation(ori)?;
            Some(format!(
                "settings put system accelerometer_rotation 0 && settings put system user_rotation {rot}"
            ))
        }
        InputEvent::Scroll { x, y, dx, dy } => {
            let x1 = px(*x, width);
            let y1 = px(*y, height);
            let step_x = (*dx * f64::from(width) * 0.15).clamp(-f64::from(width), f64::from(width));
            let step_y = (*dy * f64::from(height) * 0.15).clamp(-f64::from(height), f64::from(height));
            let x2 = (f64::from(x1) + step_x).clamp(0.0, f64::from(width)).round() as u32;
            let y2 = (f64::from(y1) + step_y).clamp(0.0, f64::from(height)).round() as u32;
            Some(format!("input swipe {x1} {y1} {x2} {y2} 120"))
        }
    }
}

/// Async closure type returning one captured screen frame (JPEG or PNG bytes).
pub type FrameCaptureFn<'a> =
    Box<dyn FnMut() -> Pin<Box<dyn Future<Output = Result<Vec<u8>>> + Send + 'a>> + Send + 'a>;

/// Pump `[u32 BE len][frame bytes]` messages over `ws` for `StreamKind::Mjpeg`.
///
/// Deduplicates byte-identical consecutive frames while emitting a periodic keepalive frame
/// every [`STREAM_KEEPALIVE_INTERVAL`] so idle screens do not stall downstream read watchdogs.
pub async fn serve_mjpeg<S>(ws: WebSocketStream<S>, mut capture: FrameCaptureFn<'_>) -> Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let (mut sink, mut stream) = ws.split();
    let mut tick = tokio::time::interval(FRAME_INTERVAL);
    tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let mut deduper = FrameDeduper::new(STREAM_KEEPALIVE_INTERVAL);
    loop {
        tokio::select! {
            _ = tick.tick() => {
                match capture().await {
                    Ok(frame) if !frame.is_empty() => {
                        if deduper.should_send(&frame, tokio::time::Instant::now()) {
                            let framed = encode_len_prefixed(&frame);
                            if sink.send(Message::Binary(framed.into())).await.is_err() {
                                break;
                            }
                        }
                    }
                    Ok(_) => {}
                    Err(e) => {
                        tracing::debug!("mjpeg frame capture failed: {e:#}");
                        tokio::time::sleep(Duration::from_millis(500)).await;
                    }
                }
            }
            msg = stream.next() => {
                match msg {
                    Some(Ok(Message::Close(_)) | Err(_)) | None => break,
                    Some(Ok(_)) => {}
                }
            }
        }
    }
    let _ = sink.send(Message::Close(None)).await;
    Ok(())
}

/// Pump `serve-sim` framed video chunks (`TAG_SEED_JPEG = 4` fallback stream) over `ws` for `StreamKind::Video`.
///
/// Deduplicates byte-identical consecutive frames while emitting a periodic keepalive frame
/// every [`STREAM_KEEPALIVE_INTERVAL`] so idle screens do not stall downstream read watchdogs.
pub async fn serve_video<S>(ws: WebSocketStream<S>, mut capture: FrameCaptureFn<'_>) -> Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let (mut sink, mut stream) = ws.split();
    let mut tick = tokio::time::interval(FRAME_INTERVAL);
    tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let mut deduper = FrameDeduper::new(STREAM_KEEPALIVE_INTERVAL);
    loop {
        tokio::select! {
            _ = tick.tick() => {
                match capture().await {
                    Ok(frame) if !frame.is_empty() => {
                        if deduper.should_send(&frame, tokio::time::Instant::now()) {
                            let chunk = encode_video_frame(TAG_SEED_JPEG, &frame);
                            if sink.send(Message::Binary(chunk.into())).await.is_err() {
                                break;
                            }
                        }
                    }
                    Ok(_) => {}
                    Err(e) => {
                        tracing::debug!("video seed frame capture failed: {e:#}");
                        tokio::time::sleep(Duration::from_millis(500)).await;
                    }
                }
            }
            msg = stream.next() => {
                match msg {
                    Some(Ok(Message::Close(_)) | Err(_)) | None => break,
                    Some(Ok(_)) => {}
                }
            }
        }
    }
    let _ = sink.send(Message::Close(None)).await;
    Ok(())
}

/// Serve interactive `serve-sim` binary input frames over `ws` (`StreamKind::Input`).
pub async fn serve_input<S>(
    ws: WebSocketStream<S>,
    device: &DeviceInfo,
    adb_bin: &str,
    adb_port: Option<u16>,
    runner: Arc<dyn CommandRunner>,
) -> Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let (mut sink, mut stream) = ws.split();
    let (base_w, base_h) = parse_screen_dimensions(device);
    let unavailable = is_input_unavailable(device);
    let initial_orientation = if base_w > base_h { "landscape_left" } else { "portrait" };

    let admitted = encode_len_prefixed(&encode_server_frame(SERVER_ADMITTED, &json!({})));
    sink.send(Message::Binary(admitted.into())).await?;

    let mut screen_cfg = json!({
        "width": base_w,
        "height": base_h,
        "orientation": initial_orientation
    });
    if unavailable {
        screen_cfg["inputUnavailable"] = Value::Bool(true);
    }
    let cfg_frame = encode_len_prefixed(&encode_server_frame(SERVER_SCREEN_CONFIG, &screen_cfg));
    sink.send(Message::Binary(cfg_frame.into())).await?;

    let mut ctx = InputDispatchCtx {
        device,
        width: base_w,
        height: base_h,
        adb_bin,
        adb_port,
        runner: &runner,
    };

    let mut buf = Vec::<u8>::new();
    let mut input_state = AndroidInputState::default();
    while let Some(Ok(msg)) = stream.next().await {
        match msg {
            Message::Binary(b) => {
                buf.extend_from_slice(&b);
                while let Some(raw_frame) = take_len_prefixed(&mut buf) {
                    if unavailable {
                        continue;
                    }
                    let Some(event) = parse_input_frame(&raw_frame) else {
                        continue;
                    };
                    dispatch_input_event(&event, &ctx, &mut input_state).await;
                    if let InputEvent::Orientation(ori) = &event
                        && ctx.device.platform == Platform::Android
                    {
                        let (new_w, new_h) = match ori.as_str() {
                            "landscape_left" | "landscape_right" => (base_w.max(base_h), base_w.min(base_h)),
                            _ => (base_w.min(base_h), base_w.max(base_h)),
                        };
                        ctx.width = new_w;
                        ctx.height = new_h;
                        let updated_cfg = json!({
                            "width": new_w,
                            "height": new_h,
                            "orientation": ori
                        });
                        let cfg = encode_len_prefixed(&encode_server_frame(SERVER_SCREEN_CONFIG, &updated_cfg));
                        if sink.send(Message::Binary(cfg.into())).await.is_err() {
                            let _ = sink.send(Message::Close(None)).await;
                            return Ok(());
                        }
                    }
                }
                if buf.len() > MAX_WIRE_FRAME_BYTES + 4 {
                    break;
                }
            }
            Message::Close(_) => break,
            _ => {}
        }
    }
    let _ = sink.send(Message::Close(None)).await;
    Ok(())
}

struct InputDispatchCtx<'a> {
    device: &'a DeviceInfo,
    width: u32,
    height: u32,
    adb_bin: &'a str,
    adb_port: Option<u16>,
    runner: &'a Arc<dyn CommandRunner>,
}

async fn dispatch_input_event(event: &InputEvent, ctx: &InputDispatchCtx<'_>, state: &mut AndroidInputState) {
    match ctx.device.platform {
        Platform::Android => {
            if let Some(shell_cmd) = translate_android_input(event, ctx.width, ctx.height, state) {
                let mut spec = CommandSpec::new(ctx.adb_bin).timeout(Duration::from_secs(5));
                if let Some(p) = ctx.adb_port {
                    let ps = p.to_string();
                    spec = spec.args(["-P", &ps]).env("ANDROID_ADB_SERVER_PORT", ps);
                }
                spec = spec.args(["-s", &ctx.device.serial, "shell", &shell_cmd]);
                let _ = ctx.runner.run(spec).await;
            }
        }
        Platform::Ios => {
            tracing::debug!(
                device = %ctx.device.id,
                ?event,
                "direct iOS touch/key input requires agent-device or HID bridge; ignoring frame"
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use crate::agent::runner::{CommandOutput, FakeRunner};
    use crate::proto::{DeviceCapabilities, DeviceKind, DeviceState};

    use super::*;

    fn sample_device(platform: Platform, driver: Option<DriverKind>) -> DeviceInfo {
        DeviceInfo {
            id: "dev-1".into(),
            platform,
            kind: DeviceKind::Virtual,
            driver,
            serial: "s-1".into(),
            model: "Test".into(),
            name: "Test".into(),
            os_version: "18.5".into(),
            class: Some("phone".into()),
            state: DeviceState::Ready,
            detail: None,
            tags: Vec::new(),
            capabilities: DeviceCapabilities::default(),
            props: BTreeMap::new(),
        }
    }

    fn png_with_dims(w: u32, h: u32) -> Vec<u8> {
        let mut out = Vec::with_capacity(24);
        out.extend_from_slice(b"\x89PNG\r\n\x1a\n");
        out.extend_from_slice(&13u32.to_be_bytes());
        out.extend_from_slice(b"IHDR");
        out.extend_from_slice(&w.to_be_bytes());
        out.extend_from_slice(&h.to_be_bytes());
        out
    }

    fn jpeg_with_sof(marker: u8, w: u16, h: u16) -> Vec<u8> {
        let mut out = vec![0xff, 0xd8];
        // APP0 segment (len 16)
        out.extend_from_slice(&[0xff, 0xe0, 0x00, 0x10]);
        out.extend_from_slice(&[0u8; 14]);
        // DHT segment (0xc4 must be skipped, not mistaken for SOF)
        out.extend_from_slice(&[0xff, 0xc4, 0x00, 0x04, 0x00, 0x00]);
        // Extra 0xff fill bytes before SOF marker
        out.extend_from_slice(&[0xff, 0xff, marker]);
        // SOF payload: len=11, precision=8, height, width, 1 component
        out.extend_from_slice(&11u16.to_be_bytes());
        out.push(8);
        out.extend_from_slice(&h.to_be_bytes());
        out.extend_from_slice(&w.to_be_bytes());
        out.extend_from_slice(&[1, 1, 0x11, 0]);
        out.extend_from_slice(&[0xff, 0xd9]);
        out
    }

    async fn duplex_ws_pair() -> (
        WebSocketStream<tokio::io::DuplexStream>,
        WebSocketStream<tokio::io::DuplexStream>,
    ) {
        use tokio_tungstenite::tungstenite::protocol::Role;
        let (a, b) = tokio::io::duplex(64 * 1024);
        let server = WebSocketStream::from_raw_socket(a, Role::Server, None).await;
        let client = WebSocketStream::from_raw_socket(b, Role::Client, None).await;
        (server, client)
    }

    #[test]
    fn input_unavailable_covers_all_ios_drivers_only() {
        assert!(is_input_unavailable(&sample_device(
            Platform::Ios,
            Some(DriverKind::IosPhysical)
        )));
        assert!(is_input_unavailable(&sample_device(
            Platform::Ios,
            Some(DriverKind::IosSimulator)
        )));
        assert!(is_input_unavailable(&sample_device(
            Platform::Ios,
            Some(DriverKind::Vphone)
        )));
        assert!(is_input_unavailable(&sample_device(Platform::Ios, None)));
        assert!(!is_input_unavailable(&sample_device(
            Platform::Android,
            Some(DriverKind::AndroidUsb)
        )));
        assert!(!is_input_unavailable(&sample_device(
            Platform::Android,
            Some(DriverKind::AndroidEmulator)
        )));
    }

    #[test]
    fn filter_and_cap_logs_tails_filters_and_caps_cleanly() {
        let raw = "INFO boot\nWARN retry\nERROR first crash\nINFO ok\nerror second crash\n";
        assert_eq!(filter_and_cap_logs(raw, 2, None, 1024), "INFO ok\nerror second crash\n");
        assert_eq!(
            filter_and_cap_logs(raw, 10, Some("ERROR"), 1024),
            "ERROR first crash\nerror second crash\n"
        );
        assert_eq!(filter_and_cap_logs(raw, 10, Some("no-match"), 1024), "");

        // Byte cap keeps newest complete lines within budget.
        let capped = filter_and_cap_logs("12345678\nabcdefgh\n", 10, None, 10);
        assert_eq!(capped, "abcdefgh\n");
        assert!(capped.len() <= 10);

        // Single huge multi-byte UTF-8 line truncates safely on a char boundary.
        let huge = "😀".repeat(20);
        let trunc = filter_and_cap_logs(&huge, 5, None, 10);
        assert!(trunc.len() <= 10);
        assert!(trunc.chars().all(|c| c == '😀'));
    }

    #[test]
    fn parse_image_dimensions_supports_png_and_jpeg_and_rejects_invalid() {
        assert_eq!(parse_image_dimensions(&png_with_dims(1179, 2556)), Some((1179, 2556)));
        assert_eq!(parse_image_dimensions(&png_with_dims(2048, 2732)), Some((2048, 2732)));
        assert_eq!(parse_image_dimensions(&png_with_dims(0, 100)), None);
        assert_eq!(parse_image_dimensions(b"\x89PNG\r\n\x1a\nshort"), None);

        // Baseline SOF0 and Progressive SOF2
        assert_eq!(
            parse_image_dimensions(&jpeg_with_sof(0xc0, 1290, 2796)),
            Some((1290, 2796))
        );
        assert_eq!(
            parse_image_dimensions(&jpeg_with_sof(0xc2, 1668, 2388)),
            Some((1668, 2388))
        );
        assert_eq!(parse_image_dimensions(&jpeg_with_sof(0xc0, 0, 100)), None);
        // Truncated / malformed JPEG
        assert_eq!(parse_image_dimensions(&[0xff, 0xd8, 0xff, 0xc0, 0x00, 0x01]), None);
        assert_eq!(parse_image_dimensions(&[0xff, 0xd8, 0xff, 0xd9]), None);
        assert_eq!(parse_image_dimensions(b"not an image"), None);
    }

    #[test]
    fn parse_screen_dimensions_defaults_by_platform_and_tablet_class() {
        let mut ios_phone = sample_device(Platform::Ios, Some(DriverKind::IosPhysical));
        assert_eq!(parse_screen_dimensions(&ios_phone), (1179, 2556));

        ios_phone.props.insert("screen".into(), "1290X2796".into());
        assert_eq!(parse_screen_dimensions(&ios_phone), (1290, 2796));

        let mut ios_tablet = sample_device(Platform::Ios, Some(DriverKind::IosSimulator));
        ios_tablet.class = Some("tablet".into());
        assert_eq!(parse_screen_dimensions(&ios_tablet), (1024, 1366));

        let mut ios_ipad_no_class = sample_device(Platform::Ios, Some(DriverKind::IosPhysical));
        ios_ipad_no_class.class = None;
        ios_ipad_no_class.model = "iPad Pro 13-inch".into();
        assert_eq!(parse_screen_dimensions(&ios_ipad_no_class), (1024, 1366));

        let mut android_tablet = sample_device(Platform::Android, Some(DriverKind::AndroidUsb));
        android_tablet.class = Some("tablet".into());
        assert_eq!(parse_screen_dimensions(&android_tablet), (1600, 2560));

        let android_phone = sample_device(Platform::Android, Some(DriverKind::AndroidEmulator));
        assert_eq!(parse_screen_dimensions(&android_phone), (1080, 2400));
    }

    #[tokio::test(start_paused = true)]
    async fn frame_deduper_suppresses_duplicates_until_keepalive() {
        let mut deduper = FrameDeduper::new(STREAM_KEEPALIVE_INTERVAL);
        let t0 = tokio::time::Instant::now();
        assert!(deduper.should_send(b"frame-A", t0));
        assert!(!deduper.should_send(b"frame-A", t0 + Duration::from_millis(200)));
        assert!(!deduper.should_send(b"frame-A", t0 + Duration::from_secs(4)));
        assert!(deduper.should_send(b"frame-A", t0 + Duration::from_secs(5)));
        assert!(!deduper.should_send(b"frame-A", t0 + Duration::from_secs(6)));
        assert!(deduper.should_send(b"frame-B", t0 + Duration::from_secs(6)));
        assert!(!deduper.should_send(b"frame-B", t0 + Duration::from_secs(10)));
        assert!(deduper.should_send(b"frame-B", t0 + Duration::from_secs(11)));
    }

    #[tokio::test]
    async fn serve_input_emits_real_dimensions_for_ios_when_input_unavailable() {
        let (server_ws, mut client_ws) = duplex_ws_pair().await;
        let mut ipad = sample_device(Platform::Ios, Some(DriverKind::IosPhysical));
        ipad.class = Some("tablet".into());
        let runner = Arc::new(FakeRunner::new());
        let srv = tokio::spawn(async move { serve_input(server_ws, &ipad, "adb", None, runner).await });

        let mut buf = Vec::new();
        let mut frames = Vec::new();
        while frames.len() < 2 {
            let Some(Ok(Message::Binary(b))) = client_ws.next().await else {
                break;
            };
            buf.extend_from_slice(&b);
            while let Some(f) = take_len_prefixed(&mut buf) {
                frames.push(f);
            }
        }
        assert_eq!(frames[0][0], SERVER_ADMITTED);
        assert_eq!(frames[1][0], SERVER_SCREEN_CONFIG);
        let cfg: Value = serde_json::from_slice(&frames[1][1..]).unwrap();
        assert_eq!(cfg["width"], 1024);
        assert_eq!(cfg["height"], 1366);
        assert_eq!(cfg["orientation"], "portrait");
        assert_eq!(cfg["inputUnavailable"], true);

        let _ = client_ws.send(Message::Close(None)).await;
        let _ = srv.await;
    }

    #[tokio::test]
    async fn serve_input_android_handles_shift_tracking_and_orientation_updates() {
        let (server_ws, mut client_ws) = duplex_ws_pair().await;
        let mut dev = sample_device(Platform::Android, Some(DriverKind::AndroidUsb));
        dev.props.insert("screen".into(), "1080x2400".into());
        let runner = Arc::new(FakeRunner::new());
        runner.on_prefix("adb", &[], CommandOutput::ok(""));
        let runner_c = runner.clone();
        let srv = tokio::spawn(async move { serve_input(server_ws, &dev, "adb", Some(5038), runner_c).await });

        // Drain initial admitted + screen config.
        let mut buf = Vec::new();
        let mut init_frames = Vec::new();
        while init_frames.len() < 2 {
            let Some(Ok(Message::Binary(b))) = client_ws.next().await else {
                break;
            };
            buf.extend_from_slice(&b);
            while let Some(f) = take_len_prefixed(&mut buf) {
                init_frames.push(f);
            }
        }
        let init_cfg: Value = serde_json::from_slice(&init_frames[1][1..]).unwrap();
        assert_eq!(init_cfg["width"], 1080);
        assert_eq!(init_cfg["height"], 2400);
        assert!(init_cfg.get("inputUnavailable").is_none());

        // Type shifted 'A', shifted '@', unshifted 'a', right-shifted '?', then rotate to landscape and tap center.
        let send_events = [
            encode_server_frame(INPUT_KEY, &json!({ "type": "down", "usage": HID_LEFT_SHIFT })),
            encode_server_frame(INPUT_KEY, &json!({ "type": "down", "usage": 4 })),
            encode_server_frame(INPUT_KEY, &json!({ "type": "down", "usage": 31 })),
            encode_server_frame(INPUT_KEY, &json!({ "type": "up", "usage": HID_LEFT_SHIFT })),
            encode_server_frame(INPUT_KEY, &json!({ "type": "down", "usage": 4 })),
            encode_server_frame(INPUT_KEY, &json!({ "type": "down", "usage": HID_RIGHT_SHIFT })),
            encode_server_frame(INPUT_KEY, &json!({ "type": "down", "usage": 56 })),
            encode_server_frame(INPUT_KEY, &json!({ "type": "up", "usage": HID_RIGHT_SHIFT })),
            encode_server_frame(INPUT_ORIENTATION, &json!({ "orientation": "landscape_left" })),
            encode_server_frame(INPUT_TOUCH, &json!({ "type": "begin", "x": 0.5, "y": 0.5 })),
            encode_server_frame(INPUT_TOUCH, &json!({ "type": "end", "x": 0.5, "y": 0.5 })),
        ];
        for ev in send_events {
            client_ws
                .send(Message::Binary(encode_len_prefixed(&ev).into()))
                .await
                .unwrap();
        }

        // Server emits updated ScreenConfig with swapped landscape dimensions.
        let updated_frame = loop {
            if let Some(f) = take_len_prefixed(&mut buf) {
                break f;
            }
            let Some(Ok(Message::Binary(b))) = client_ws.next().await else {
                panic!("stream ended before updated ScreenConfig");
            };
            buf.extend_from_slice(&b);
        };
        assert_eq!(updated_frame[0], SERVER_SCREEN_CONFIG);
        let updated_cfg: Value = serde_json::from_slice(&updated_frame[1..]).unwrap();
        assert_eq!(updated_cfg["width"], 2400);
        assert_eq!(updated_cfg["height"], 1080);
        assert_eq!(updated_cfg["orientation"], "landscape_left");

        client_ws.send(Message::Close(None)).await.unwrap();
        srv.await.unwrap().unwrap();

        let shell_cmds: Vec<String> = runner
            .recorded()
            .into_iter()
            .filter_map(|c| c.args.last().cloned())
            .collect();
        assert_eq!(
            shell_cmds,
            vec![
                "input text 'A'",
                "input text '@'",
                "input keyevent KEYCODE_A",
                "input text '?'",
                "settings put system accelerometer_rotation 0 && settings put system user_rotation 1",
                "input tap 1200 540",
            ]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn serve_video_and_mjpeg_dedup_and_emit_periodic_keepalive() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        // 1. serve_video: frame 0 -> A (sent), frames 1..5 -> A (deduped), frame 6 -> B (sent),
        //    frames 7..35 -> B (keepalive sent at +5s).
        let (srv_ws, mut cli_ws) = duplex_ws_pair().await;
        let count = Arc::new(AtomicUsize::new(0));
        let count_c = count.clone();
        let capture: FrameCaptureFn<'static> = Box::new(move || {
            let n = count_c.fetch_add(1, Ordering::Relaxed);
            Box::pin(async move {
                if n < 6 {
                    Ok(b"FRAME_A".to_vec())
                } else {
                    Ok(b"FRAME_B".to_vec())
                }
            })
        });
        let srv = tokio::spawn(async move { serve_video(srv_ws, capture).await });

        // Read first frame (FRAME_A).
        let f1 = match cli_ws.next().await.unwrap().unwrap() {
            Message::Binary(b) => b,
            other => panic!("expected binary, got {other:?}"),
        };
        assert_eq!(decode_video_frame(&f1).unwrap().1, b"FRAME_A");

        // Advance 1s (5 ticks of identical FRAME_A) -> next frame emitted must be FRAME_B, not duplicate A!
        tokio::time::advance(Duration::from_millis(1200)).await;
        let f2 = match cli_ws.next().await.unwrap().unwrap() {
            Message::Binary(b) => b,
            other => panic!("expected binary, got {other:?}"),
        };
        assert_eq!(decode_video_frame(&f2).unwrap().1, b"FRAME_B");

        // Advance 5.2s -> keepalive FRAME_B must be emitted!
        tokio::time::advance(Duration::from_millis(5200)).await;
        let f3 = match cli_ws.next().await.unwrap().unwrap() {
            Message::Binary(b) => b,
            other => panic!("expected binary, got {other:?}"),
        };
        assert_eq!(decode_video_frame(&f3).unwrap().1, b"FRAME_B");
        let _ = cli_ws.send(Message::Close(None)).await;
        let _ = srv.await;

        // 2. serve_mjpeg: identical frames deduped until keepalive.
        let (srv_m, mut cli_m) = duplex_ws_pair().await;
        let m_count = Arc::new(AtomicUsize::new(0));
        let m_count_c = m_count.clone();
        let m_cap: FrameCaptureFn<'static> = Box::new(move || {
            let n = m_count_c.fetch_add(1, Ordering::Relaxed);
            Box::pin(async move {
                if n < 4 {
                    Ok(b"MJPEG_1".to_vec())
                } else {
                    Ok(b"MJPEG_2".to_vec())
                }
            })
        });
        let m_srv = tokio::spawn(async move { serve_mjpeg(srv_m, m_cap).await });

        let mut mbuf = Vec::new();
        let m1 = match cli_m.next().await.unwrap().unwrap() {
            Message::Binary(b) => {
                mbuf.extend_from_slice(&b);
                take_len_prefixed(&mut mbuf).unwrap()
            }
            other => panic!("expected binary, got {other:?}"),
        };
        assert_eq!(m1, b"MJPEG_1");

        tokio::time::advance(Duration::from_millis(1000)).await;
        let m2 = match cli_m.next().await.unwrap().unwrap() {
            Message::Binary(b) => {
                mbuf.extend_from_slice(&b);
                take_len_prefixed(&mut mbuf).unwrap()
            }
            other => panic!("expected binary, got {other:?}"),
        };
        assert_eq!(m2, b"MJPEG_2");

        tokio::time::advance(Duration::from_millis(5200)).await;
        let m3 = match cli_m.next().await.unwrap().unwrap() {
            Message::Binary(b) => {
                mbuf.extend_from_slice(&b);
                take_len_prefixed(&mut mbuf).unwrap()
            }
            other => panic!("expected binary, got {other:?}"),
        };
        assert_eq!(m3, b"MJPEG_2");
        let _ = cli_m.send(Message::Close(None)).await;
        let _ = m_srv.await;
    }
}
