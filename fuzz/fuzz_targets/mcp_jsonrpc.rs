#![no_main]
//! MCP JSON-RPC 2.0 stdio framing (`farm::mcp::handle_rpc`): arbitrary lines must never panic
//! and every response must be a valid JSON-RPC 2.0 envelope.

use std::sync::{Arc, OnceLock};

use farm::agent::runner::FakeRunner;
use farm::api::FarmClient;
use farm::mcp::{McpState, handle_rpc};
use libfuzzer_sys::fuzz_target;
use serde_json::Value;

fn runtime() -> &'static tokio::runtime::Runtime {
    static RT: OnceLock<tokio::runtime::Runtime> = OnceLock::new();
    RT.get_or_init(|| {
        farm::util::install_tls_provider();
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("build fuzz tokio runtime")
    })
}

fuzz_target!(|data: &[u8]| {
    // Cap input size to avoid spending iterations parsing multi-megabyte JSON blobs.
    if data.len() > 64 * 1024 {
        return;
    }
    let line = String::from_utf8_lossy(data);

    // Avoid triggering network tool calls during pure JSON-RPC framing fuzzing if a generated
    // payload happens to invoke `tools/call`; exercise all non-network methods and malformed envelopes
    // directly while still fuzzing `tools/call` missing-arg and unknown-tool branches.
    let is_network_tool = serde_json::from_str::<Value>(&line).ok().is_some_and(|v| {
        v.get("method").and_then(Value::as_str) == Some("tools/call")
            && matches!(
                v.pointer("/params/name").and_then(Value::as_str),
                Some(
                    "list_devices"
                        | "lease_device"
                        | "lease_status"
                        | "run_on_device"
                        | "rotate_device"
                        | "release_device"
                        | "screenshot_device"
                )
            )
    });
    if is_network_tool {
        return;
    }

    let rt = runtime();
    rt.block_on(async {
        let client = FarmClient::new("http://127.0.0.1:1", None).expect("build FarmClient");
        let mut state = McpState::with_runner(client, Arc::new(FakeRunner::new()));
        if let Some(resp) = handle_rpc(&mut state, &line).await {
            let obj = resp.as_object().expect("JSON-RPC response must be an object");
            assert_eq!(obj.get("jsonrpc").and_then(Value::as_str), Some("2.0"));
            assert!(obj.contains_key("result") ^ obj.contains_key("error"));
        }
    });
});
