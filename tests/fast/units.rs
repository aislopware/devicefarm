use std::collections::{BTreeMap, HashMap};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
use std::sync::Arc;

use axum::http::StatusCode;
use proptest::prelude::*;
use rstest::rstest;
use serde_json::{Value, json};

use farm::adb;
use farm::agent::AgentConfig;
use farm::api::{
    ApiError as ClientApiError, FarmClient, FarmConfig, HubProfile, HubSource, active_profile_name, derive_hub_name,
    load_config_from, masked_config_json, normalize_hub_url, normalize_proxy_url, resolve_target_with,
    run_token_command, save_config_to, validate_hub_name,
};
use farm::client::{lease_env_map, parse_range_secs, resolve_requester, resolve_run_id};
use farm::hub::adpolicy::{Pin, pin_rpc};
use farm::hub::alloc::{Affinity, choose, os_matches, validate_lease_id};
use farm::hub::identity::{Kind, is_tailnet, parse_whois};
use farm::hub::proxyproto::{self, Header};
use farm::hub::releases;
use farm::hub::stats::{self, Span};
use farm::hub::streams::{encode_avcc_end_frame, image_response, rewrite_preflight_upload_url};
use farm::hub::{HubConfig, LeaseRow, adb_principal, may_use, tailnet_or_local, vlogs};
use farm::local::{
    render_agent_config_toml, render_agent_launchd_plist, render_agent_systemd_unit, render_hub_config_toml,
};
use farm::proto::{Access, AuditEntry, DeviceView, LeaseView, Platform};
use farm::util::{
    Clock, FakeClock, SystemClock, credential_path, fmt_rfc3339, fmt_ts, glob_match, hex_encode, is_loopback_url,
    sha256_hex, short_id, split_host, token, urlencode,
};

use crate::common::{BASE_TS, android_device, ios_sim_device, synthetic_jpeg, synthetic_png, test_principal};

// ---------------- util ----------------

#[rstest]
#[case("alice@example.com", "alice@example.com", true)]
#[case("*@example.com", "alice@example.com", true)]
#[case("*@example.com", "ALICE@EXAMPLE.COM", true)]
#[case("*@example.com", "alice@other.test", false)]
#[case("tag:ci-*", "tag:ci-runner-1", true)]
#[case("tag:ci-*", "tag:dev-runner-1", false)]
#[case("dev-*-01", "dev-a-01", true)]
#[case("dev-*-01", "dev-a-02", false)]
#[case("a*b*c", "axxxbyyyc", true)]
#[case("a*b*c", "axxxbyyy", false)]
#[case("", "", true)]
#[case("*", "", true)]
fn glob_match_cases(#[case] pat: &str, #[case] text: &str, #[case] expected: bool) {
    assert_eq!(glob_match(pat, text), expected);
}

proptest! {
    #[test]
    fn glob_exact_string_without_wildcards_matches_itself(s in "[a-zA-Z0-9@._:-]{0,32}") {
        prop_assert!(glob_match(&s, &s));
        prop_assert!(glob_match("*", &s));
    }
}

#[rstest]
#[case("farm.example.com", ("farm.example.com", None))]
#[case("farm.example.com:8780", ("farm.example.com", Some("8780")))]
#[case("127.0.0.1:8780", ("127.0.0.1", Some("8780")))]
#[case("[::1]", ("[::1]", None))]
#[case("[::1]:8780", ("[::1]", Some("8780")))]
#[case("[fd7a:115c:a1e0::1]:443", ("[fd7a:115c:a1e0::1]", Some("443")))]
fn split_host_cases(#[case] input: &str, #[case] expected: (&str, Option<&str>)) {
    assert_eq!(split_host(input), expected);
}

#[test]
fn ids_tokens_and_hashing() {
    let a = short_id();
    let b = short_id();
    assert_eq!(a.len(), 12);
    assert!(a.chars().all(|c| c.is_ascii_hexdigit()));
    assert_ne!(a, b);

    let t = token(24);
    assert_eq!(t.len(), 32);
    assert!(t.chars().all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_')));
    assert_eq!(hex_encode(&[0x00, 0xab, 0xff]), "00abff");
    assert_eq!(
        sha256_hex("hello"),
        "2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824"
    );
}

#[test]
fn clock_and_formatting_helpers() {
    let fake = FakeClock::new(BASE_TS);
    assert_eq!(fake.now_unix(), BASE_TS);
    fake.advance(90);
    assert_eq!(fake.now_unix(), BASE_TS + 90);
    fake.set(BASE_TS + 500);
    assert_eq!(fake.now_unix(), BASE_TS + 500);

    let sys = SystemClock;
    assert!(sys.now_unix() > 1_700_000_000);

    assert_eq!(fmt_rfc3339(0), "1970-01-01T00:00:00Z");
    let local_ts = fmt_ts(BASE_TS);
    assert_eq!(local_ts.len(), 19, "expected YYYY-MM-DD HH:MM:SS, got {local_ts}");
    assert_eq!(&local_ts[4..5], "-");
    assert_eq!(&local_ts[10..11], " ");
    assert_eq!(urlencode("a b+c/d"), "a%20b%2Bc%2Fd");
    assert_eq!(credential_path("/etc/farm/secret"), "/etc/farm/secret");
}

#[rstest]
#[case("http://127.0.0.1:8780", true)]
#[case("http://localhost:8780", true)]
#[case("http://[::1]:8780", true)]
#[case("https://localhost", true)]
#[case("https://farm.example.com", false)]
#[case("http://100.64.0.1:8780", false)]
fn loopback_url_cases(#[case] url: &str, #[case] expected: bool) {
    assert_eq!(is_loopback_url(url), expected);
}

// ---------------- os_matches & validate_lease_id ----------------

#[rstest]
#[case("18.5", "18", true)]
#[case("18.5", "18.5", true)]
#[case("18.5.1", "18.5", true)]
#[case("18.5.1", "18.5.1", true)]
#[case("18.5.1", "18.5.2", false)]
#[case("iOS 18.5", ">=18", true)]
#[case("18.5", ">=18.5", true)]
#[case("18.4", ">=18.5", false)]
#[case("18.5", "<=18", true)]
#[case("19.0", "<=18", false)]
#[case("18.5", ">18.4,<19", true)]
#[case("17.9", "17..19", true)]
#[case("19.0", "17..19", false)]
#[case("19.2", "17..=19", true)]
#[case("20.0", "17..=19", false)]
#[case("15", "==15", true)]
#[case("unknown", ">=14", false)]
fn os_matches_matrix(#[case] actual: &str, #[case] expr: &str, #[case] expected: bool) {
    assert_eq!(os_matches(actual, expr), expected);
}

#[rstest]
#[case("ci-run-42", true)]
#[case("lease_abc.123", true)]
#[case("", false)]
#[case("has space", false)]
#[case("bad/slash", false)]
#[case("bad:colon", false)]
fn validate_lease_id_cases(#[case] id: &str, #[case] ok: bool) {
    assert_eq!(validate_lease_id(id).is_ok(), ok);
}

#[test]
fn validate_lease_id_length_limit() {
    assert!(validate_lease_id(&"a".repeat(128)).is_ok());
    assert!(validate_lease_id(&"a".repeat(129)).is_err());
}

// ---------------- access policy & identity ----------------

fn sample_lease(principal: &str, kind: Kind, node_id: Option<&str>, bound_ip: Option<&str>) -> LeaseRow {
    LeaseRow {
        id: "lease-001".into(),
        device_id: "android-TEST01".into(),
        principal: principal.into(),
        principal_kind: kind.as_str().into(),
        node_id: node_id.map(str::to_string),
        node_name: None,
        bound_ip: bound_ip.map(str::to_string),
        purpose: None,
        options: "{}".into(),
        agent_device_token: Some("tok-1".into()),
        sticky_hit: 0,
        created_at: BASE_TS,
        expires_at: BASE_TS + 1800,
        ended_at: None,
        end_reason: None,
    }
}

#[rstest]
#[case("alice@example.com", Kind::User, false, "alice@example.com", Kind::User, None, true)]
#[case("bob@example.com", Kind::User, false, "alice@example.com", Kind::User, None, false)]
#[case("admin@example.com", Kind::User, true, "alice@example.com", Kind::User, None, true)]
#[case("token:ci", Kind::Token, false, "token:ci", Kind::Token, None, true)]
#[case("token:other", Kind::Token, false, "token:ci", Kind::Token, None, false)]
#[case(
    "node:runner-1",
    Kind::Tagged,
    false,
    "node:runner-1",
    Kind::Tagged,
    Some("node-1"),
    true
)]
#[case(
    "node:runner-1",
    Kind::Tagged,
    false,
    "node:runner-1",
    Kind::Tagged,
    Some("node-2"),
    false
)]
#[case("local", Kind::Local, false, "alice@example.com", Kind::User, None, false)]
#[case("local", Kind::Local, true, "alice@example.com", Kind::User, None, true)]
fn may_use_matrix(
    #[case] caller: &str,
    #[case] caller_kind: Kind,
    #[case] caller_admin: bool,
    #[case] owner: &str,
    #[case] owner_kind: Kind,
    #[case] lease_node: Option<&str>,
    #[case] allowed: bool,
) {
    let lease = sample_lease(owner, owner_kind, lease_node, None);
    let p = test_principal(caller, caller_kind, caller_admin);
    assert_eq!(may_use(&lease, &p), allowed);
}

#[test]
fn may_use_handover_token_is_strictly_lease_scoped() {
    let mut lease = sample_lease("alice@example.com", Kind::User, None, None);
    let mut p = test_principal("alice@example.com", Kind::Token, false);
    p.handover_lease_id = Some("lease-001".into());
    assert!(may_use(&lease, &p));

    // Different lease id is rejected even for the same principal name.
    let mut other = lease.clone();
    other.id = "lease-002".into();
    assert!(!may_use(&other, &p));

    // Ended lease is rejected even for matching handover lease id.
    lease.ended_at = Some(BASE_TS + 10);
    assert!(!may_use(&lease, &p));
}

#[test]
fn adb_principal_fallback_rules() {
    let peer = IpAddr::V4(Ipv4Addr::new(192, 0, 2, 55));
    let lease = sample_lease("token:ci", Kind::Token, None, Some("192.0.2.55"));
    let ok = adb_principal(Err("no whois"), Some(&lease), peer).unwrap();
    assert_eq!(ok.name, "token:ci");
    assert_eq!(ok.kind, Kind::Token);

    // Wrong peer IP is rejected.
    let other_ip = IpAddr::V4(Ipv4Addr::new(192, 0, 2, 99));
    assert!(adb_principal(Err("no whois"), Some(&lease), other_ip).is_err());

    // Node-bound lease cannot fall back to raw IP.
    let node_lease = sample_lease("token:ci", Kind::Token, Some("n1"), Some("192.0.2.55"));
    assert!(adb_principal(Err("no whois"), Some(&node_lease), peer).is_err());

    // User lease cannot fall back to raw IP.
    let user_lease = sample_lease("alice@example.com", Kind::User, None, Some("192.0.2.55"));
    assert!(adb_principal(Err("no whois"), Some(&user_lease), peer).is_err());
}

#[rstest]
#[case("127.0.0.1", true, false)]
#[case("::1", true, false)]
#[case("100.64.0.1", true, true)]
#[case("100.127.255.254", true, true)]
#[case("::ffff:100.64.1.2", true, false)]
#[case("fd7a:115c:a1e0::1", true, true)]
#[case("192.0.2.1", false, false)]
#[case("10.0.0.1", false, false)]
fn ip_classification(#[case] ip_str: &str, #[case] ok_tailnet_or_local: bool, #[case] raw_tailnet: bool) {
    let ip: IpAddr = ip_str.parse().unwrap();
    assert_eq!(tailnet_or_local(ip), ok_tailnet_or_local);
    assert_eq!(is_tailnet(&ip), raw_tailnet);
}

#[test]
fn parse_whois_user_and_tagged_node() {
    let user_json = json!({
        "Node": { "StableID": "node-abc", "ID": 42, "Name": "laptop.tailnet.example.", "ComputedName": "laptop" },
        "UserProfile": { "LoginName": "alice@example.com", "DisplayName": "Alice Example" }
    });
    let w = parse_whois(user_json.to_string().as_bytes()).unwrap();
    assert_eq!(w.node_id, "node-abc");
    assert_eq!(w.node_name, "laptop");
    assert_eq!(w.login.as_deref(), Some("alice@example.com"));
    assert_eq!(w.display.as_deref(), Some("Alice Example"));

    let tagged_json = json!({
        "Node": {
            "ID": 99,
            "Name": "ci-runner.tailnet.example.",
            "Tags": ["tag:ci"]
        },
        "UserProfile": { "LoginName": "tagged-devices" }
    });
    let wt = parse_whois(tagged_json.to_string().as_bytes()).unwrap();
    assert_eq!(wt.node_id, "99");
    assert_eq!(wt.node_name, "ci-runner");
    assert!(wt.login.is_none());
    assert_eq!(wt.tags, vec!["tag:ci"]);
}

// ---------------- allocator choose ----------------

#[test]
fn choose_sticky_and_fairness_rules() {
    let history = vec![
        Affinity {
            principal: "alice@example.com".into(),
            device_id: "dev-b".into(),
            last_used: BASE_TS - 100,
            uses: 2,
        },
        Affinity {
            principal: "bob@example.com".into(),
            device_id: "dev-a".into(),
            last_used: BASE_TS - 50,
            uses: 5,
        },
    ];
    let free = vec!["dev-a".into(), "dev-b".into(), "dev-c".into()];
    // Sticky hit for Alice picks dev-b.
    assert_eq!(
        choose(free.clone(), &history, "alice@example.com", true),
        Some(("dev-b".into(), true))
    );
    // Sticky disabled avoids other people's home devices (dev-a, dev-b) and picks unused dev-c.
    assert_eq!(
        choose(free.clone(), &history, "alice@example.com", false),
        Some(("dev-c".into(), false))
    );
    // New user Charlie also gets unused dev-c rather than stealing Bob/Alice's home device.
    assert_eq!(
        choose(free, &history, "charlie@example.com", true),
        Some(("dev-c".into(), false))
    );
}

proptest! {
    #[test]
    fn choose_invariants(
        free in prop::collection::vec("dev-[0-9]", 0..8),
        history in prop::collection::vec(
            ("(alice|bob|ci)", "dev-[0-9]", 1_i64..1000, 1_i64..20),
            0..12
        ),
        sticky in any::<bool>()
    ) {
        let hist: Vec<Affinity> = history
            .into_iter()
            .map(|(p, d, t, u)| Affinity { principal: p, device_id: d, last_used: t, uses: u })
            .collect();
        let res = choose(free.clone(), &hist, "alice", sticky);
        if free.is_empty() {
            prop_assert!(res.is_none());
        } else {
            let (picked, hit) = res.unwrap();
            prop_assert!(free.contains(&picked));
            let has_mine = hist.iter().any(|h| h.principal == "alice" && h.device_id == picked);
            if hit {
                prop_assert!(sticky && has_mine);
            } else if sticky {
                prop_assert!(!free.iter().any(|f| hist.iter().any(|h| h.principal == "alice" && &h.device_id == f)));
            }
        }
    }
}

// ---------------- adpolicy ----------------

#[test]
fn adpolicy_pins_android_ios_and_batch_steps() {
    let android_pin = Pin {
        platform: Platform::Android,
        udid_or_serial: Some("TESTANDROID01".into()),
        name: "Pixel 9".into(),
        ios_simulator_device_set: None,
    };
    let req = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "agent-device.command",
        "params": {
            "command": "batch",
            "flags": { "platform": "macos", "serial": "EVIL", "target": "desktop" },
            "steps": [
                { "command": "tap", "flags": { "udid": "OTHER", "androidDeviceAllowlist": "*" } }
            ]
        }
    });
    let pinned: Value =
        serde_json::from_slice(&pin_rpc(&serde_json::to_vec(&req).unwrap(), &android_pin).unwrap()).unwrap();
    let top_flags = &pinned["params"]["flags"];
    assert_eq!(top_flags["platform"], "android");
    assert_eq!(top_flags["target"], "mobile");
    assert_eq!(top_flags["serial"], "TESTANDROID01");
    assert_eq!(top_flags["androidDeviceAllowlist"], "TESTANDROID01");
    assert!(top_flags.get("udid").is_none());

    let step_flags = &pinned["params"]["steps"][0]["flags"];
    assert_eq!(step_flags["serial"], "TESTANDROID01");
    assert!(step_flags.get("udid").is_none());

    let ios_pin = Pin {
        platform: Platform::Ios,
        udid_or_serial: Some("11111111-1111-4111-8111-111111111111".into()),
        name: "iPhone 16".into(),
        ios_simulator_device_set: None,
    };
    let ios_req = json!({ "method": "agent_device.command", "params": {} });
    let ios_pinned: Value =
        serde_json::from_slice(&pin_rpc(&serde_json::to_vec(&ios_req).unwrap(), &ios_pin).unwrap()).unwrap();
    assert_eq!(ios_pinned["params"]["flags"]["platform"], "ios");
    assert_eq!(
        ios_pinned["params"]["flags"]["udid"],
        "11111111-1111-4111-8111-111111111111"
    );

    let unnamed = Pin {
        platform: Platform::Ios,
        udid_or_serial: None,
        name: "vphone-1".into(),
        ios_simulator_device_set: None,
    };
    let vp_pinned: Value =
        serde_json::from_slice(&pin_rpc(&serde_json::to_vec(&ios_req).unwrap(), &unnamed).unwrap()).unwrap();
    assert_eq!(vp_pinned["params"]["flags"]["device"], "vphone-1");

    // Refuses non-command methods and malformed JSON.
    let bad_method = json!({ "method": "agent_device.shutdown", "params": {} });
    assert!(pin_rpc(&serde_json::to_vec(&bad_method).unwrap(), &android_pin).is_err());
    assert!(pin_rpc(b"not-json", &android_pin).is_err());
}

// ---------------- proxyproto ----------------

#[test]
fn proxyproto_v2_parses_ipv4_ipv6_local_and_rejects_bad() {
    let sig = b"\r\n\r\n\0\r\nQUIT\n";

    // IPv4 TCP
    let mut v4 = Vec::from(&sig[..]);
    v4.extend_from_slice(&[0x21, 0x11, 0x00, 0x0c]);
    v4.extend_from_slice(&[100, 64, 0, 7, 127, 0, 0, 1]);
    v4.extend_from_slice(&54321u16.to_be_bytes());
    v4.extend_from_slice(&8780u16.to_be_bytes());
    assert_eq!(
        proxyproto::parse(&v4),
        Ok(Header::Proxy("100.64.0.7:54321".parse().unwrap()))
    );

    // IPv6 TCP
    let src6: Ipv6Addr = "fd7a:115c:a1e0::42".parse().unwrap();
    let dst6: Ipv6Addr = "::1".parse().unwrap();
    let mut v6 = Vec::from(&sig[..]);
    v6.extend_from_slice(&[0x21, 0x21, 0x00, 0x24]);
    v6.extend_from_slice(&src6.octets());
    v6.extend_from_slice(&dst6.octets());
    v6.extend_from_slice(&12345u16.to_be_bytes());
    v6.extend_from_slice(&8780u16.to_be_bytes());
    assert_eq!(
        proxyproto::parse(&v6),
        Ok(Header::Proxy(std::net::SocketAddr::new(IpAddr::V6(src6), 12345)))
    );

    // LOCAL command
    let mut local = Vec::from(&sig[..]);
    local.extend_from_slice(&[0x20, 0x00, 0x00, 0x00]);
    assert_eq!(proxyproto::parse(&local), Ok(Header::Local));

    // Invalid signature / version / short
    assert!(proxyproto::parse(b"short").is_err());
    let mut bad_ver = local.clone();
    bad_ver[12] = 0x11;
    assert!(proxyproto::parse(&bad_ver).is_err());
}

proptest! {
    #[test]
    fn proxyproto_never_panics(bytes in prop::collection::vec(any::<u8>(), 0..96)) {
        let _ = proxyproto::parse(&bytes);
    }
}

// ---------------- stats / usage conservation ----------------

#[test]
fn usage_bucket_and_failed_handling() {
    assert_eq!(stats::bucket_for(0, 3600, None), 300);
    assert_eq!(stats::bucket_for(0, 86_400, None), 3600);
    assert_eq!(stats::bucket_for(0, 86_400 * 10, None), 6 * 3600);
    assert_eq!(stats::bucket_for(0, 86_400 * 60, None), 86_400);
    assert!(stats::bucket_for(0, 100_000, Some(1)) >= 60);

    let platforms = HashMap::from([("android-1".into(), Platform::Android), ("ios-1".into(), Platform::Ios)]);
    let spans = vec![
        Span {
            device_id: "android-1".into(),
            principal: "alice@example.com".into(),
            principal_kind: "user".into(),
            created_at: BASE_TS,
            ended_at: Some(BASE_TS + 600),
            sticky_hit: 1,
            end_reason: Some("released".into()),
        },
        Span {
            device_id: "ios-1".into(),
            principal: "token:ci".into(),
            principal_kind: "token".into(),
            created_at: BASE_TS + 100,
            ended_at: Some(BASE_TS + 120),
            sticky_hit: 0,
            end_reason: Some("prepare-failed".into()),
        },
    ];
    let u = stats::usage(&spans, &platforms, BASE_TS, BASE_TS + 3600, 300, BASE_TS + 3600);
    assert_eq!(u.totals.leases, 1);
    assert_eq!(u.totals.failed, 1);
    assert_eq!(u.totals.sticky_hits, 1);
    assert_eq!(u.totals.seconds, 600);
}

proptest! {
    #[test]
    fn usage_conserves_seconds_across_all_views(
        entries in prop::collection::vec(
            (0usize..4, 0usize..3, -600i64..4200, prop::option::of(1i64..1800), any::<bool>()),
            0..25
        )
    ) {
        let from = 1_750_000_000_i64;
        let to = from + 3600;
        let now = from + 3000;
        let dev_ids = ["android-0", "android-1", "ios-0", "ios-1"];
        let users = ["alice@example.com", "bob@example.com", "token:ci"];
        let platforms: HashMap<String, Platform> = HashMap::from([
            ("android-0".into(), Platform::Android),
            ("android-1".into(), Platform::Android),
            ("ios-0".into(), Platform::Ios),
            ("ios-1".into(), Platform::Ios),
        ]);
        let spans: Vec<Span> = entries
            .into_iter()
            .map(|(di, ui, start_off, dur_opt, failed)| {
                let created = from + start_off;
                Span {
                    device_id: dev_ids[di].into(),
                    principal: users[ui].into(),
                    principal_kind: if ui == 2 { "token" } else { "user" }.into(),
                    created_at: created,
                    ended_at: dur_opt.map(|d| created + d),
                    sticky_hit: 0,
                    end_reason: if failed { Some("prepare-failed".into()) } else { Some("released".into()) },
                }
            })
            .collect();
        let u = stats::usage(&spans, &platforms, from, to, 300, now);
        let series_sum: i64 = u.series.iter().map(|p| p.android + p.ios).sum();
        let dev_sum: i64 = u.devices.iter().map(|d| d.seconds).sum();
        let who_sum: i64 = u.principals.iter().map(|p| p.seconds).sum();
        prop_assert_eq!(series_sum, u.totals.seconds);
        prop_assert_eq!(dev_sum, u.totals.seconds);
        prop_assert_eq!(who_sum, u.totals.seconds);
    }
}

// ---------------- adb framing, vlogs, releases, streams ----------------

#[test]
fn adb_packet_encode_and_parse_header() {
    let payload = b"host::features=shell_v2";
    let pkt = adb::encode(0x4e58_4e43, 0x0100_0001, 256 * 1024, payload);
    let hdr: [u8; 24] = pkt[..24].try_into().unwrap();
    let (cmd, arg0, arg1, len) = adb::parse_header(&hdr, 256 * 1024).unwrap();
    assert_eq!(cmd, 0x4e58_4e43);
    assert_eq!(arg0, 0x0100_0001);
    assert_eq!(arg1, 256 * 1024);
    assert_eq!(len as usize, payload.len());

    // Corrupted magic fails.
    let mut bad = hdr;
    bad[20] ^= 0xff;
    assert!(adb::parse_header(&bad, 256 * 1024).is_err());

    // Oversized payload fails.
    let mut big = adb::encode(0x4554_5257, 1, 2, &[]);
    big[12..16].copy_from_slice(&(u32::MAX).to_le_bytes());
    let big_hdr: [u8; 24] = big[..24].try_into().unwrap();
    assert!(adb::parse_header(&big_hdr, 4096).is_err());
}

proptest! {
    #[test]
    fn adb_encode_parse_roundtrip(cmd in any::<u32>(), a0 in any::<u32>(), a1 in any::<u32>(), data in prop::collection::vec(any::<u8>(), 0..512)) {
        let encoded = adb::encode(cmd, a0, a1, &data);
        let hdr: [u8; 24] = encoded[..24].try_into().unwrap();
        let (c, r0, r1, len) = adb::parse_header(&hdr, 4096).unwrap();
        prop_assert_eq!((c, r0, r1, len as usize), (cmd, a0, a1, data.len()));
        prop_assert_eq!(&encoded[24..], data.as_slice());
    }
}

#[test]
fn vlogs_urls_and_json_line_snapshot() {
    assert_eq!(
        vlogs::insert_url("https://logs.example.com/"),
        "https://logs.example.com/insert/jsonline?_stream_fields=app,host&_time_field=_time&_msg_field=_msg"
    );
    let explore = vlogs::explore_url("https://grafana.example.com/", "devicefarm");
    assert!(explore.starts_with("https://grafana.example.com/explore?orgId=1&left="));
    assert!(explore.contains("VictoriaLogs"));

    let entry = AuditEntry {
        id: 7,
        ts: BASE_TS,
        principal: "alice@example.com".into(),
        node: Some("workstation".into()),
        src_ip: Some("100.64.0.10".into()),
        action: "lease.create".into(),
        device_id: Some("android-TESTANDROID01".into()),
        lease_id: Some("lease0000001".into()),
        detail: Some("minutes=30".into()),
    };
    insta::assert_json_snapshot!("vlogs_audit_line", vlogs::to_line(&entry, "devicefarm", "farm-hub"));
}

#[test]
fn releases_hub_url_and_install_script() {
    assert_ne!(releases::FILES.len(), 0);
    assert_eq!(releases::hub_url(Some("farm.example.com")), "https://farm.example.com");
    assert_eq!(
        releases::hub_url(Some("farm.example.com:8780")),
        "http://farm.example.com:8780"
    );
    assert_eq!(releases::hub_url(Some("127.0.0.1:8780")), "http://127.0.0.1:8780");
    // Host injection characters are rejected and fall back safely.
    let safe = releases::hub_url(Some("evil.test;rm -rf /"));
    assert!(!safe.contains(';'));
    assert!(!safe.contains("rm"));

    let resp = releases::script(Some("https://farm.example.com"), None);
    assert_eq!(resp.status(), StatusCode::OK);
}

#[test]
fn streams_helpers_preflight_avcc_and_image_response() {
    let preflight = json!({
        "uploadId": "up-123",
        "upload": {
            "url": "http://127.0.0.1:4801/agent-device/upload/direct/up-123?token=abc"
        }
    });
    let rewritten: Value = serde_json::from_slice(&rewrite_preflight_upload_url(
        &serde_json::to_vec(&preflight).unwrap(),
        "https://farm.example.com/",
        "/v1/leases/l-1/agent-device",
    ))
    .unwrap();
    assert_eq!(
        rewritten["upload"]["url"],
        "https://farm.example.com/v1/leases/l-1/agent-device/upload/direct/up-123?token=abc"
    );

    let end = encode_avcc_end_frame("expired");
    let (tag, payload, consumed) = farm::agent::stream::decode_video_frame(&end).unwrap();
    assert_eq!(tag, farm::agent::stream::TAG_END);
    assert_eq!(consumed, end.len());
    let parsed: Value = serde_json::from_slice(payload).unwrap();
    assert_eq!(parsed["reason"], "expired");

    let png_resp = image_response(synthetic_png());
    assert_eq!(png_resp.headers()["content-type"], "image/png");
    let jpg_resp = image_response(synthetic_jpeg());
    assert_eq!(jpg_resp.headers()["content-type"], "image/jpeg");
}

// ---------------- client helpers & exit codes ----------------

#[rstest]
#[case(400, "INVALID_REQUEST", 2)]
#[case(0, "CONFIG_ERROR", 2)]
#[case(0, "TRANSPORT_ERROR", 16)]
#[case(401, "UNAUTHORIZED", 12)]
#[case(403, "FORBIDDEN", 13)]
#[case(404, "LEASE_NOT_FOUND", 10)]
#[case(409, "LEASE_ID_IN_USE", 14)]
#[case(410, "LEASE_ENDED", 14)]
#[case(429, "LIMIT_REACHED", 11)]
#[case(503, "NONE_FREE", 11)]
#[case(500, "INTERNAL_ERROR", 1)]
fn api_error_semantic_exit_codes(#[case] status: u16, #[case] code: &str, #[case] expected_code: u8) {
    let e = ClientApiError {
        status,
        code: code.into(),
        message: "err".into(),
        hint: None,
    };
    assert_eq!(e.exit_code(), expected_code);
}

#[test]
fn client_pure_helpers() {
    assert_eq!(resolve_requester(Some("custom-agent")), "custom-agent");
    assert_eq!(resolve_run_id(Some("run-99")), Some("run-99".into()));

    assert_eq!(parse_range_secs("30m"), Ok(1800));
    assert_eq!(parse_range_secs("24h"), Ok(86_400));
    assert_eq!(parse_range_secs("7d"), Ok(7 * 86_400));
    assert_eq!(parse_range_secs("120s"), Ok(120));
    assert!(parse_range_secs("0h").is_err());
    assert!(parse_range_secs("abc").is_err());

    let android = android_device("TESTANDROID01", "Pixel 9", "15");
    let android_view = DeviceView {
        info: android.clone(),
        agent: "agent-1".into(),
        online: true,
        disabled: false,
        adb_port: Some(19_001),
        leased_by: Some("alice@example.com".into()),
        lease_id: Some("l-1".into()),
        lease_expires_at: Some(BASE_TS + 1800),
        lease_created_at: Some(BASE_TS),
        lease_purpose: None,
        agent_device_version: Some("0.14.0".into()),
    };
    let lease = LeaseView {
        id: "l-1".into(),
        device_id: android.id,
        platform: Platform::Android,
        device_name: android.name,
        principal: "alice@example.com".into(),
        purpose: None,
        run_id: Some("run-1".into()),
        label: Some("e2e".into()),
        created_at: BASE_TS,
        expires_at: BASE_TS + 1800,
        ended_at: None,
        end_reason: None,
        sticky_hit: false,
        access: Some(Access {
            adb: Some("farm.example.com:19001".into()),
            agent_device_url: Some("https://farm.example.com/v1/leases/l-1/agent-device".into()),
            agent_device_token: Some("tok-123".into()),
            device_selector: Some("farm.example.com:19001".into()),
            stream_url: Some("https://farm.example.com/v1/leases/l-1/stream".into()),
            mjpeg_url: Some("https://farm.example.com/v1/leases/l-1/stream.mjpeg".into()),
            input_ws_url: Some("wss://farm.example.com/v1/leases/l-1/input".into()),
            screenshot_url: Some("https://farm.example.com/v1/leases/l-1/screenshot".into()),
        }),
    };
    let env: BTreeMap<String, String> = lease_env_map(&lease, Some(&android_view), Some("https://farm.example.com"));
    assert_eq!(
        env.get("FARM_HUB").map(String::as_str),
        Some("https://farm.example.com")
    );
    assert_eq!(env.get("FARM_LEASE").map(String::as_str), Some("l-1"));
    assert_eq!(
        env.get("ANDROID_SERIAL").map(String::as_str),
        Some("farm.example.com:19001")
    );
    assert_eq!(
        env.get("AGENT_DEVICE_DAEMON_BASE_URL").map(String::as_str),
        Some("https://farm.example.com/v1/leases/l-1/agent-device")
    );
    assert_eq!(
        env.get("AGENT_DEVICE_DAEMON_AUTH_TOKEN").map(String::as_str),
        Some("tok-123")
    );

    // iOS Simulator exports IOS_SIMULATOR_UDID and SIMCTL_DEVICE_SET when present.
    let mut sim = ios_sim_device(
        "11111111-1111-4111-8111-111111111111",
        "iPhone 16",
        "18.5",
        farm::proto::DeviceState::Ready,
    );
    sim.props
        .insert("simctl_device_set".into(), "/tmp/farm/ios/devices".into());
    let sim_view = DeviceView {
        info: sim.clone(),
        agent: "agent-1".into(),
        online: true,
        disabled: false,
        adb_port: None,
        leased_by: None,
        lease_id: None,
        lease_expires_at: None,
        lease_created_at: None,
        lease_purpose: None,
        agent_device_version: None,
    };
    let ios_lease = LeaseView {
        id: "l-2".into(),
        device_id: sim.id,
        platform: Platform::Ios,
        device_name: sim.name,
        principal: "alice@example.com".into(),
        purpose: None,
        run_id: None,
        label: None,
        created_at: BASE_TS,
        expires_at: BASE_TS + 1800,
        ended_at: None,
        end_reason: None,
        sticky_hit: false,
        access: Some(Access {
            device_selector: Some("11111111-1111-4111-8111-111111111111".into()),
            ..Access::default()
        }),
    };
    let ios_env = lease_env_map(&ios_lease, Some(&sim_view), Some("http://127.0.0.1:8780"));
    assert_eq!(
        ios_env.get("FARM_HUB").map(String::as_str),
        Some("http://127.0.0.1:8780")
    );
    assert_eq!(
        ios_env.get("IOS_SIMULATOR_UDID").map(String::as_str),
        Some("11111111-1111-4111-8111-111111111111")
    );
    assert_eq!(
        ios_env.get("SIMCTL_DEVICE_SET").map(String::as_str),
        Some("/tmp/farm/ios/devices")
    );
}

#[test]
fn fake_clock_arc_dyn() {
    let c: Arc<dyn Clock> = Arc::new(FakeClock::new(42));
    assert_eq!(c.now_unix(), 42);
}

// ---------------- multi-hub config & service renderers ----------------

#[test]
fn multi_hub_config_roundtrip_legacy_compat_and_masking() {
    let dir = tempfile::tempdir().unwrap();

    // Missing config -> default
    assert_eq!(
        load_config_from(&dir.path().join("missing.toml")).unwrap(),
        FarmConfig::default()
    );

    // Legacy flat config parses cleanly with zero breaking changes
    let legacy_path = dir.path().join("legacy.toml");
    std::fs::write(
        &legacy_path,
        "hub = \"https://legacy.example.ts.net\"\ntoken = \"legacy-secret\"\ntheme = \"dark\"\nrefresh_secs = 4\n",
    )
    .unwrap();
    let legacy = load_config_from(&legacy_path).unwrap();
    assert_eq!(legacy.hub.as_deref(), Some("https://legacy.example.ts.net"));
    assert_eq!(legacy.token.as_deref(), Some("legacy-secret"));
    assert_eq!(active_profile_name(&legacy), "legacy");

    // Multi-hub config round-trip with Unix 0600 enforcement
    let mut cfg = FarmConfig {
        current: Some("office".into()),
        token: Some("top-level-secret".into()),
        theme: Some("light".into()),
        refresh_secs: Some(3),
        default_minutes: Some(45),
        ..FarmConfig::default()
    };
    cfg.hubs.insert(
        "office".into(),
        HubProfile {
            url: "https://office.example.ts.net".into(),
            token: Some("office-raw-secret".into()),
            token_file: None,
            token_command: None,
            label: Some("Office Lab".into()),
        },
    );
    cfg.hubs.insert(
        "ci".into(),
        HubProfile {
            url: "https://ci.example.com".into(),
            token: None,
            token_file: Some("/tmp/ci.token".into()),
            token_command: Some(vec!["echo".into(), "tok".into()]),
            label: None,
        },
    );

    let path = dir.path().join("farm").join("config.toml");
    save_config_to(&path, &cfg).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        assert_eq!(std::fs::metadata(&path).unwrap().permissions().mode() & 0o777, 0o600);
    }
    assert_eq!(load_config_from(&path).unwrap(), cfg);
    assert_eq!(active_profile_name(&cfg), "office");

    // Masked JSON never leaks any raw token
    let masked = masked_config_json(&cfg);
    assert_eq!(masked["token"], "***");
    assert_eq!(masked["hubs"]["office"]["token"], "***");
    assert_eq!(masked["hubs"]["ci"]["token_file"], "/tmp/ci.token");
    assert!(!masked.to_string().contains("office-raw-secret"));
    assert!(!masked.to_string().contains("top-level-secret"));
}

#[rstest]
#[case("https://farm.example.ts.net/", Ok("https://farm.example.ts.net"))]
#[case("HTTP://127.0.0.1:8780///", Ok("http://127.0.0.1:8780"))]
#[case("http://[::1]:8780/", Ok("http://[::1]:8780"))]
#[case("", Err(()))]
#[case("farm.example.ts.net", Err(()))]
#[case("ftp://farm.example.ts.net", Err(()))]
#[case("https://", Err(()))]
#[case("https://farm.example.ts.net:70000", Err(()))]
fn normalize_hub_url_matrix(#[case] raw: &str, #[case] expected: Result<&str, ()>) {
    match expected {
        Ok(want) => assert_eq!(normalize_hub_url(raw).unwrap(), want),
        Err(()) => assert!(normalize_hub_url(raw).is_err()),
    }
}

#[rstest]
#[case("https://devicefarm.ts.example.dev", "devicefarm")]
#[case("https://Office-Lab.example.com:8780/", "office-lab")]
#[case("https://local.example.com", "local-hub")]
#[case("http://100.64.0.12:8780", "100-64-0-12")]
#[case("http://127.0.0.1:8780", "loopback")]
#[case("", "hub")]
fn derive_hub_name_matrix(#[case] url: &str, #[case] expected: &str) {
    let derived = derive_hub_name(url);
    assert_eq!(derived, expected);
    assert!(validate_hub_name(&derived).is_ok());
}

#[rstest]
#[case("office", true)]
#[case("prod.us-1_a", true)]
#[case("", false)]
#[case("local", false)]
#[case("LOCAL", false)]
#[case("bad/slash", false)]
#[case("bad..dots", false)]
fn validate_hub_name_matrix(#[case] name: &str, #[case] ok: bool) {
    assert_eq!(validate_hub_name(name).is_ok(), ok);
}

#[rstest]
#[case(
    (true, Some("https://flag.example.com"), Some("staging")),
    (Some("https://env.example.com"), Some("office")),
    (Some("office"), Some("https://legacy.example.com")),
    ("local", true, HubSource::Local)
)]
#[case(
    (false, Some("https://flag.example.com/"), Some("staging")),
    (Some("https://env.example.com"), Some("office")),
    (Some("office"), Some("https://legacy.example.com")),
    ("flag", false, HubSource::Flag)
)]
#[case(
    (false, None, Some("staging")),
    (Some("https://env.example.com/"), Some("office")),
    (Some("office"), Some("https://legacy.example.com")),
    ("env", false, HubSource::Env)
)]
#[case(
    (false, None, Some("staging")),
    (None, Some("office")),
    (Some("office"), Some("https://legacy.example.com")),
    ("staging", false, HubSource::Profile("staging".into()))
)]
#[case(
    (false, None, None),
    (None, Some("staging")),
    (Some("office"), Some("https://legacy.example.com")),
    ("staging", false, HubSource::Profile("staging".into()))
)]
#[case(
    (false, None, Some("local")),
    (None, None),
    (Some("office"), Some("https://legacy.example.com")),
    ("local", true, HubSource::Local)
)]
#[case(
    (false, None, None),
    (None, None),
    (Some("office"), Some("https://legacy.example.com")),
    ("office", false, HubSource::Profile("office".into()))
)]
#[case(
    (false, None, None),
    (None, None),
    (Some("local"), Some("https://legacy.example.com")),
    ("local", true, HubSource::Local)
)]
#[case(
    (false, None, None),
    (None, None),
    (None, Some("https://legacy.example.com/")),
    ("legacy", false, HubSource::LegacyConfig)
)]
#[case(
    (false, None, None),
    (None, None),
    (None, None),
    ("local", true, HubSource::Local)
)]
fn resolve_target_with_priority_matrix(
    #[case] flags: (bool, Option<&str>, Option<&str>),
    #[case] env: (Option<&str>, Option<&str>),
    #[case] cfg_fields: (Option<&str>, Option<&str>),
    #[case] expected: (&str, bool, HubSource),
) {
    let (local_flag, hub_flag, profile_flag) = flags;
    let (env_hub, env_profile) = env;
    let (current, legacy_hub) = cfg_fields;
    let (expected_name, expected_local, expected_source) = expected;
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("local.url"), "http://127.0.0.1:9191\n").unwrap();
    std::fs::write(dir.path().join("local.token"), "local-tok\n").unwrap();
    let tok_file = dir.path().join("staging.token");
    std::fs::write(&tok_file, "staging-file-tok\n").unwrap();

    let mut cfg = FarmConfig {
        current: current.map(str::to_string),
        hub: legacy_hub.map(str::to_string),
        token: Some("legacy-tok".into()),
        ..FarmConfig::default()
    };
    cfg.hubs.insert(
        "office".into(),
        HubProfile {
            url: "https://office.example.ts.net".into(),
            token: Some("office-tok".into()),
            ..HubProfile::default()
        },
    );
    cfg.hubs.insert(
        "staging".into(),
        HubProfile {
            url: "https://staging.example.ts.net".into(),
            token_file: Some(tok_file.display().to_string()),
            ..HubProfile::default()
        },
    );

    let resolved = resolve_target_with(
        &cfg,
        hub_flag,
        profile_flag,
        None,
        local_flag,
        env_hub,
        env_profile,
        None,
        Some(dir.path()),
    )
    .unwrap();
    assert_eq!(resolved.name, expected_name);
    assert_eq!(resolved.use_local, expected_local);
    assert_eq!(resolved.source, expected_source);
    if expected_name == "staging" {
        assert_eq!(resolved.token.as_deref(), Some("staging-file-tok"));
    }
}

#[test]
fn resolve_target_unknown_profile_errors_and_token_command_works() {
    let mut cfg = FarmConfig::default();
    assert!(resolve_target_with(&cfg, None, Some("missing"), None, false, None, None, None, None).is_err());
    #[cfg(unix)]
    {
        let cmd = vec!["/bin/sh".into(), "-c".into(), "printf ' cmd-secret \\n'".into()];
        assert_eq!(run_token_command(&cmd).as_deref(), Some("cmd-secret"));
        cfg.hubs.insert(
            "cmdhub".into(),
            HubProfile {
                url: "https://cmd.example.ts.net".into(),
                token_command: Some(cmd),
                ..HubProfile::default()
            },
        );
        let r = resolve_target_with(&cfg, None, Some("cmdhub"), None, false, None, None, None, None).unwrap();
        assert_eq!(r.token.as_deref(), Some("cmd-secret"));
    }
}

#[test]
fn hub_and_agent_config_and_service_renderers() {
    let hub_toml = render_hub_config_toml(
        "0.0.0.0:8780",
        std::path::Path::new("/var/lib/farm/farm.db"),
        Some("https://farm.example.ts.net"),
        true,
        Some("alice@example.com"),
        Some("lab-mac"),
        Some("0123456789abcdef"),
    );
    let hub_cfg: HubConfig = toml::from_str(&hub_toml).unwrap();
    assert_eq!(hub_cfg.listen, "0.0.0.0:8780");
    assert_eq!(hub_cfg.public_url.as_deref(), Some("https://farm.example.ts.net"));
    assert!(hub_cfg.tailnet_only);
    assert_eq!(hub_cfg.admins, vec!["alice@example.com"]);
    assert_eq!(hub_cfg.agents.len(), 1);
    assert_eq!(hub_cfg.agents[0].id, "lab-mac");
    assert_eq!(hub_cfg.agents[0].token_sha256, "0123456789abcdef");

    let agent_toml = render_agent_config_toml(
        "https://farm.example.ts.net/v1/agent/ws",
        "lab-mac",
        Some(std::path::Path::new("/tmp/agent-lab-mac.token")),
        None,
        true,
        true,
        true,
        false,
    );
    assert!(!agent_toml.contains("\ntoken ="));
    let agent_cfg: AgentConfig = toml::from_str(&agent_toml).unwrap();
    assert_eq!(agent_cfg.hub, "wss://farm.example.ts.net");
    assert_eq!(agent_cfg.id, "lab-mac");
    assert_eq!(agent_cfg.token_file.as_deref(), Some("/tmp/agent-lab-mac.token"));
    assert!(agent_cfg.android.unwrap().enabled);
    assert!(!agent_cfg.ios_sim.unwrap().enabled);

    let agent_http = render_agent_config_toml(
        "http://10.0.0.2:8780/agent/connect",
        "linux-1",
        None,
        Some(&["cat".into(), "/run/secrets/tok".into()]),
        true,
        false,
        false,
        false,
    );
    let agent_http_cfg: AgentConfig = toml::from_str(&agent_http).unwrap();
    assert_eq!(agent_http_cfg.hub, "ws://10.0.0.2:8780");

    let plist = render_agent_launchd_plist(
        std::path::Path::new("/usr/local/bin/farm"),
        std::path::Path::new("/Users/alice/.config/farm/agent.toml"),
        std::path::Path::new("/Users/alice/.farm/agent.log"),
    );
    assert!(plist.contains("io.aislopware.farm.agent"));
    assert!(plist.contains("<string>agent</string>"));
    assert!(plist.contains("--config"));

    let unit = render_agent_systemd_unit(
        std::path::Path::new("/usr/local/bin/farm"),
        std::path::Path::new("/etc/farm/agent.toml"),
    );
    assert!(unit.contains("ExecStart=\"/usr/local/bin/farm\" agent --config \"/etc/farm/agent.toml\""));
    assert!(unit.contains("Restart=always"));
}

#[rstest]
#[case(
    "https://farm.example.ts.net",
    "http://farm.example.ts.net:80/v1/leases/l1/agent-device",
    "https://farm.example.ts.net/v1/leases/l1/agent-device"
)]
#[case(
    "https://farm.example.ts.net",
    "http://FARM.EXAMPLE.TS.NET/v1/leases/l1/screenshot",
    "https://farm.example.ts.net/v1/leases/l1/screenshot"
)]
#[case(
    "https://farm.example.ts.net",
    "ws://farm.example.ts.net:80/v1/leases/l1/input",
    "wss://farm.example.ts.net/v1/leases/l1/input"
)]
#[case(
    "https://farm.example.ts.net",
    "ws://farm.example.ts.net/v1/leases/l1/input",
    "wss://farm.example.ts.net/v1/leases/l1/input"
)]
#[case(
    "https://farm.example.ts.net:8443",
    "http://farm.example.ts.net:80/v1/leases/l1/stream",
    "https://farm.example.ts.net:8443/v1/leases/l1/stream"
)]
#[case(
    "https://farm.example.ts.net:8443",
    "ws://farm.example.ts.net:80/v1/leases/l1/input",
    "wss://farm.example.ts.net:8443/v1/leases/l1/input"
)]
#[case(
    "https://farm.example.ts.net",
    "http://farm.example.ts.net:8780/v1/leases/l1/stream",
    "http://farm.example.ts.net:8780/v1/leases/l1/stream"
)]
#[case(
    "https://farm.example.ts.net",
    "http://other.example.ts.net:80/v1/leases/l1/stream",
    "http://other.example.ts.net:80/v1/leases/l1/stream"
)]
#[case(
    "http://farm.example.ts.net:8780",
    "http://farm.example.ts.net:80/v1/leases/l1/stream",
    "http://farm.example.ts.net:80/v1/leases/l1/stream"
)]
#[case(
    "https://farm.example.ts.net",
    "https://farm.example.ts.net/v1/leases/l1/stream",
    "https://farm.example.ts.net/v1/leases/l1/stream"
)]
#[case(
    "https://farm.example.ts.net",
    "wss://farm.example.ts.net/v1/leases/l1/input",
    "wss://farm.example.ts.net/v1/leases/l1/input"
)]
fn normalize_proxy_url_matrix(#[case] base: &str, #[case] returned: &str, #[case] expected: &str) {
    assert_eq!(normalize_proxy_url(base, returned), expected);
}

#[test]
fn farm_client_normalizes_lease_access_and_handover_urls() {
    let client = FarmClient::new("https://farm.example.ts.net", None).unwrap();
    let mut lease = LeaseView {
        id: "l1".into(),
        device_id: "ios-1".into(),
        platform: Platform::Ios,
        device_name: "iPhone 16".into(),
        principal: "alice@example.com".into(),
        purpose: None,
        run_id: None,
        label: None,
        created_at: BASE_TS,
        expires_at: BASE_TS + 1800,
        ended_at: None,
        end_reason: None,
        sticky_hit: false,
        access: Some(Access {
            adb: None,
            agent_device_url: Some("http://farm.example.ts.net:80/v1/leases/l1/agent-device".into()),
            agent_device_token: Some("tok".into()),
            device_selector: Some("UDID".into()),
            stream_url: Some("http://farm.example.ts.net:80/v1/leases/l1/stream".into()),
            mjpeg_url: Some("http://farm.example.ts.net/v1/leases/l1/stream.mjpeg".into()),
            input_ws_url: Some("ws://farm.example.ts.net:80/v1/leases/l1/input".into()),
            screenshot_url: Some("http://farm.example.ts.net:80/v1/leases/l1/screenshot".into()),
        }),
    };
    client.normalize_lease_access(&mut lease);
    let a = lease.access.unwrap();
    assert_eq!(
        a.agent_device_url.as_deref(),
        Some("https://farm.example.ts.net/v1/leases/l1/agent-device")
    );
    assert_eq!(
        a.stream_url.as_deref(),
        Some("https://farm.example.ts.net/v1/leases/l1/stream")
    );
    assert_eq!(
        a.mjpeg_url.as_deref(),
        Some("https://farm.example.ts.net/v1/leases/l1/stream.mjpeg")
    );
    assert_eq!(
        a.input_ws_url.as_deref(),
        Some("wss://farm.example.ts.net/v1/leases/l1/input")
    );
    assert_eq!(
        a.screenshot_url.as_deref(),
        Some("https://farm.example.ts.net/v1/leases/l1/screenshot")
    );

    let mut ho = farm::proto::HandoverResponse {
        lease_id: "l1".into(),
        token: "htok".into(),
        expires_at: BASE_TS + 600,
        agent_device_url: Some("http://farm.example.ts.net:80/v1/leases/l1/agent-device".into()),
        stream_url: Some("http://farm.example.ts.net:80/v1/leases/l1/stream".into()),
        mjpeg_url: Some("http://farm.example.ts.net:80/v1/leases/l1/stream.mjpeg".into()),
        input_ws_url: Some("ws://farm.example.ts.net:80/v1/leases/l1/input".into()),
    };
    client.normalize_handover(&mut ho);
    assert_eq!(
        ho.agent_device_url.as_deref(),
        Some("https://farm.example.ts.net/v1/leases/l1/agent-device")
    );
    assert_eq!(
        ho.input_ws_url.as_deref(),
        Some("wss://farm.example.ts.net/v1/leases/l1/input")
    );
}

#[test]
fn parse_df_usage_bytes_macos_and_linux() {
    let mac = "\
Filesystem     1024-blocks      Used Available Capacity iused      ifree %iused  Mounted on
/dev/disk3s1s1   482797652  13434688  55923676    20%  486811  559236760    0%   /
";
    assert_eq!(
        farm::agent::health::parse_df_usage_bytes(mac),
        Some((482_797_652 * 1024, 55_923_676 * 1024))
    );

    let linux = "\
Filesystem                        1K-blocks    Used Available Use% Mounted on
/dev/mapper/ubuntu--vg-ubuntu--lv  53788992 8033276  42990916  16% /
";
    assert_eq!(
        farm::agent::health::parse_df_usage_bytes(linux),
        Some((53_788_992 * 1024, 42_990_916 * 1024))
    );
}

#[test]
fn agent_msg_host_health_roundtrip() {
    let msg = farm::proto::AgentMsg::HostHealth {
        health: farm::proto::HostHealth {
            memory_total_bytes: Some(34_359_738_368),
            memory_available_bytes: Some(17_179_869_184),
            memory_pressure: 1,
            disks: vec![farm::proto::HostDisk {
                path: "/Volumes/CIStore".into(),
                total_bytes: 1_000_000_000_000,
                available_bytes: 240_000_000_000,
            }],
        },
    };
    let json = serde_json::to_string(&msg).unwrap();
    assert!(json.contains("\"type\":\"host_health\""));
    let parsed: farm::proto::AgentMsg = serde_json::from_str(&json).unwrap();
    match parsed {
        farm::proto::AgentMsg::HostHealth { health } => {
            assert_eq!(health.memory_total_bytes, Some(34_359_738_368));
            assert_eq!(health.memory_pressure, 1);
            assert_eq!(health.disks.len(), 1);
            assert_eq!(health.disks[0].path, "/Volumes/CIStore");
        }
        other => panic!("unexpected variant: {other:?}"),
    }
}
