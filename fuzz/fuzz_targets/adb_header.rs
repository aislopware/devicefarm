#![no_main]
//! adb packet headers come straight from the network (any `adb connect` client).

use farm::adb::{encode, parse_header};
use libfuzzer_sys::fuzz_target;

fuzz_target!(|input: ([u8; 24], u32, Vec<u8>)| {
    let (h, max, data) = input;
    if let Ok((cmd, a0, a1, len)) = parse_header(&h, max) {
        // Accepted headers stay within the documented bound.
        assert!(len <= max.max(256 * 1024).saturating_mul(4));
        let pkt = encode(cmd, a0, a1, &data);
        let back: [u8; 24] = pkt[..24].try_into().expect("encoded header is 24 bytes");
        let (c, x, y, n) = parse_header(&back, u32::MAX).expect("encoded header must parse");
        assert_eq!((c, x, y, n as usize), (cmd, a0, a1, data.len()));
    }
});
