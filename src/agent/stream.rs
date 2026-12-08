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
use tokio::io::{AsyncRead, AsyncWrite};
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
        79 => Some("KEYCODE_DPAD_RIGHT"),
        80 => Some("KEYCODE_DPAD_LEFT"),
        81 => Some("KEYCODE_DPAD_DOWN"),
        82 => Some("KEYCODE_DPAD_UP"),
        _ => None,
    }
}

/// Parse a `"WxH"` resolution string (e.g. `"1080x2400"` from `wm size`).
pub fn parse_screen_dimensions(device: &DeviceInfo) -> (u32, u32) {
    if let Some(raw) = device.props.get("screen")
        && let Some((w, h)) = raw.split_once('x')
        && let (Ok(w), Ok(h)) = (w.trim().parse::<u32>(), h.trim().parse::<u32>())
        && w > 0
        && h > 0
    {
        return (w, h);
    }
    match device.platform {
        Platform::Ios => (1179, 2556),
        Platform::Android => (1080, 2400),
    }
}

/// Translate one [`InputEvent`] into an Android `input ...` shell command, tracking touch drag state.
pub fn translate_android_input(
    event: &InputEvent,
    width: u32,
    height: u32,
    touch_start: &mut Option<(f64, f64)>,
) -> Option<String> {
    let px = |u: f64, dim: u32| (u.clamp(0.0, 1.0) * f64::from(dim)).round() as u32;
    match event {
        InputEvent::Touch { kind, x, y } => match kind.as_str() {
            "begin" => {
                *touch_start = Some((*x, *y));
                None
            }
            "end" => {
                let (sx, sy) = touch_start.take().unwrap_or((*x, *y));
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
        InputEvent::Key { down: true, usage } => {
            let kc = hid_usage_to_android_keycode(*usage)?;
            Some(format!("input keyevent {kc}"))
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
        InputEvent::Key { down: false, .. } | InputEvent::Orientation(_) => None,
    }
}

/// Async closure type returning one captured screen frame (JPEG or PNG bytes).
pub type FrameCaptureFn<'a> =
    Box<dyn FnMut() -> Pin<Box<dyn Future<Output = Result<Vec<u8>>> + Send + 'a>> + Send + 'a>;

/// Pump `[u32 BE len][frame bytes]` messages over `ws` for `StreamKind::Mjpeg`.
pub async fn serve_mjpeg<S>(ws: WebSocketStream<S>, mut capture: FrameCaptureFn<'_>) -> Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let (mut sink, mut stream) = ws.split();
    let mut tick = tokio::time::interval(FRAME_INTERVAL);
    loop {
        tokio::select! {
            _ = tick.tick() => {
                match capture().await {
                    Ok(frame) if !frame.is_empty() => {
                        let framed = encode_len_prefixed(&frame);
                        if sink.send(Message::Binary(framed.into())).await.is_err() {
                            break;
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
pub async fn serve_video<S>(ws: WebSocketStream<S>, mut capture: FrameCaptureFn<'_>) -> Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let (mut sink, mut stream) = ws.split();
    let mut tick = tokio::time::interval(FRAME_INTERVAL);
    loop {
        tokio::select! {
            _ = tick.tick() => {
                match capture().await {
                    Ok(frame) if !frame.is_empty() => {
                        let chunk = encode_video_frame(TAG_SEED_JPEG, &frame);
                        if sink.send(Message::Binary(chunk.into())).await.is_err() {
                            break;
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
    let (width, height) = parse_screen_dimensions(device);
    let unavailable = is_input_unavailable(device);

    let admitted = encode_len_prefixed(&encode_server_frame(SERVER_ADMITTED, &json!({})));
    sink.send(Message::Binary(admitted.into())).await?;

    let screen_cfg = if unavailable {
        json!({
            "width": 1,
            "height": 1,
            "orientation": "portrait",
            "inputUnavailable": true
        })
    } else {
        json!({
            "width": width,
            "height": height,
            "orientation": "portrait"
        })
    };
    let cfg_frame = encode_len_prefixed(&encode_server_frame(SERVER_SCREEN_CONFIG, &screen_cfg));
    sink.send(Message::Binary(cfg_frame.into())).await?;

    let ctx = InputDispatchCtx {
        device,
        width,
        height,
        adb_bin,
        adb_port,
        runner: &runner,
    };

    let mut buf = Vec::<u8>::new();
    let mut touch_start: Option<(f64, f64)> = None;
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
                    dispatch_input_event(&event, &ctx, &mut touch_start).await;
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

async fn dispatch_input_event(event: &InputEvent, ctx: &InputDispatchCtx<'_>, touch_start: &mut Option<(f64, f64)>) {
    match ctx.device.platform {
        Platform::Android => {
            if let Some(shell_cmd) = translate_android_input(event, ctx.width, ctx.height, touch_start) {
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
}
