#![no_main]
//! Host headers, config globs, tailscaled WhoIs responses, PROXY protocol v2 headers,
//! OS version/range expressions, custom lease IDs, and URL query encoding.

use arbitrary::Arbitrary;
use farm::hub::alloc::{os_matches, validate_lease_id};
use farm::hub::identity::parse_whois;
use farm::hub::proxyproto::{header_len, parse as parse_proxyproto};
use farm::util::{glob_match, split_host, urlencode};
use libfuzzer_sys::fuzz_target;

#[derive(Debug, Arbitrary)]
struct TextFuzzInput {
    host: String,
    glob: String,
    haystack: String,
    os_actual: String,
    os_expr: String,
    lease_id: String,
    raw: Vec<u8>,
}

fuzz_target!(|input: TextFuzzInput| {
    let (h, p) = split_host(&input.host);
    match p {
        Some(port) => assert_eq!(format!("{h}:{port}"), input.host),
        None => assert_eq!(h, input.host),
    }

    let _ = glob_match(&input.glob, &input.haystack);
    assert!(glob_match("*", &input.haystack));

    let _ = parse_whois(&input.raw);

    if let Ok(fixed) = <[u8; 16]>::try_from(input.raw.get(..16).unwrap_or_default())
        && let Ok(total) = header_len(&fixed)
    {
        assert!(total >= 16);
    }
    let _ = parse_proxyproto(&input.raw);

    let _ = os_matches(&input.os_actual, &input.os_expr);
    let _ = validate_lease_id(&input.lease_id);
    let _ = urlencode(&input.host);
});
