//! Pillar 3 (Regression Bridge) — Replay every fuzz seed under `fuzz/seeds/<target>/`
//! on every `just test-fast` run so fuzzing corpora double as permanent fast regression tests.

use std::path::Path;

use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
use ratatui::Terminal;
use ratatui::backend::TestBackend;

use farm::adb;
use farm::agent::stream::{decode_video_frame, parse_input_frame, take_len_prefixed};
use farm::api::FarmClient;
use farm::hub::adpolicy::{Pin, pin_rpc};
use farm::hub::alloc::{os_matches, validate_lease_id};
use farm::hub::identity::parse_whois;
use farm::hub::proxyproto;
use farm::hub::streams::rewrite_preflight_upload_url;
use farm::mcp::{McpState, handle_rpc};
use farm::passthrough::{build_ad_args, build_adb_args, build_simctl_args};
use farm::proto::{AgentMsg, HubMsg, LeaseRequest, Platform};
use farm::tui::state::Msg;
use farm::tui::update::update;
use farm::tui::views::render;
use farm::util::{glob_match, split_host};

use crate::common::BASE_TS;
use crate::tui_state::sample_tui_state;

fn read_seed_files(target_dir: &Path) -> Vec<Vec<u8>> {
    let Ok(rd) = std::fs::read_dir(target_dir) else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for ent in rd.flatten() {
        let p = ent.path();
        if p.is_file()
            && let Ok(bytes) = std::fs::read(&p)
        {
            out.push(bytes);
        }
    }
    out
}

#[tokio::test]
async fn replay_all_fuzz_seeds_without_panicking() {
    let seeds_root = Path::new(env!("CARGO_MANIFEST_DIR")).join("fuzz").join("seeds");
    if !seeds_root.is_dir() {
        return;
    }

    let android_pin = Pin {
        platform: Platform::Android,
        udid_or_serial: Some("TESTANDROID01".into()),
        name: "Pixel 9".into(),
        ios_simulator_device_set: None,
    };
    let ios_pin = Pin {
        platform: Platform::Ios,
        udid_or_serial: Some("11111111-1111-4111-8111-111111111111".into()),
        name: "iPhone 16".into(),
        ios_simulator_device_set: None,
    };

    let Ok(targets) = std::fs::read_dir(&seeds_root) else {
        return;
    };
    for ent in targets.flatten() {
        let dir = ent.path();
        if !dir.is_dir() {
            continue;
        }
        let name = ent.file_name().to_string_lossy().to_string();
        for data in read_seed_files(&dir) {
            let as_str = String::from_utf8_lossy(&data);
            match name.as_str() {
                "adb_header" => {
                    if data.len() >= 24 {
                        let hdr: [u8; 24] = data[..24].try_into().unwrap();
                        let _ = adb::parse_header(&hdr, 256 * 1024);
                    }
                }
                "proto_json" | "protocol_json" => {
                    let _ = serde_json::from_slice::<AgentMsg>(&data);
                    let _ = serde_json::from_slice::<HubMsg>(&data);
                    let _ = serde_json::from_slice::<LeaseRequest>(&data);
                }
                "parsers" | "text_parsers" => {
                    let _ = split_host(&as_str);
                    let _ = glob_match(&as_str, "alice@example.com");
                    let _ = parse_whois(&data);
                    let _ = proxyproto::parse(&data);
                    let _ = os_matches("18.5", &as_str);
                    let _ = validate_lease_id(&as_str);
                }
                "ad_pin" => {
                    let _ = pin_rpc(&data, &android_pin);
                    let _ = pin_rpc(&data, &ios_pin);
                    let _ = rewrite_preflight_upload_url(&data, "https://farm.example.com", "/v1/agent-device");
                }
                "cli_passthrough" => {
                    let args: Vec<String> = as_str.split('\0').map(str::to_string).collect();
                    let _ = build_simctl_args("11111111-1111-4111-8111-111111111111", Some("/tmp/set"), &args);
                    let _ = build_adb_args("TESTANDROID01", Some(5038), &args);
                    let _ = build_ad_args("lease-1", "/tmp/farm-ad-lease-1", &args);
                }
                "stream_framing" => {
                    let _ = decode_video_frame(&data);
                    let mut buf = data.clone();
                    while take_len_prefixed(&mut buf).is_some() {}
                    let _ = parse_input_frame(&data);
                }
                "mcp_jsonrpc" => {
                    let client = FarmClient::new("http://127.0.0.1:1", None).unwrap();
                    let mut state = McpState::new(client);
                    for line in as_str.lines() {
                        let _ = handle_rpc(&mut state, line).await;
                    }
                }
                "tui_events" => {
                    let mut state = sample_tui_state(true);
                    for &b in &data {
                        let code = match b % 16 {
                            0 => KeyCode::Tab,
                            1 => KeyCode::Enter,
                            2 => KeyCode::Esc,
                            3 => KeyCode::Up,
                            4 => KeyCode::Down,
                            5 => KeyCode::Backspace,
                            _ => KeyCode::Char(char::from(b'!' + (b % 90))),
                        };
                        let _ = update(&mut state, Msg::Key(KeyEvent::new(code, KeyModifiers::NONE)), BASE_TS);
                    }
                    let mut term = Terminal::new(TestBackend::new(80, 24)).unwrap();
                    let _ = term.draw(|f| render(f, &state, BASE_TS));
                }
                _ => {
                    // Exercise generic parsers for any future seed directory without failing.
                    let _ = serde_json::from_slice::<serde_json::Value>(&data);
                }
            }
        }
    }
}
