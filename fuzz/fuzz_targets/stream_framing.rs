#![no_main]
//! Live video/MJPEG/input binary wire framing (`serve-sim` AVCC + length-prefixed input frames).

use arbitrary::Arbitrary;
use farm::agent::stream::{
    decode_video_frame, encode_len_prefixed, encode_video_frame, hid_usage_to_android_keycode, parse_input_frame,
    take_len_prefixed, translate_android_input,
};
use libfuzzer_sys::fuzz_target;

#[derive(Debug, Arbitrary)]
struct StreamFuzzInput {
    raw_stream: Vec<u8>,
    video_tag: u8,
    video_payload: Vec<u8>,
    input_frame: Vec<u8>,
    width: u32,
    height: u32,
    hid_usage: u8,
}

fuzz_target!(|input: StreamFuzzInput| {
    // 1. Arbitrary length-prefixed framing decode must terminate cleanly without panicking.
    let mut buf = input.raw_stream.clone();
    while let Some(frame) = take_len_prefixed(&mut buf) {
        let mut touch_start = None;
        if let Some(ev) = parse_input_frame(&frame) {
            let _ = translate_android_input(&ev, input.width, input.height, &mut touch_start);
        }
    }

    // 2. Round-trip invariant for length-prefixed frames (bounded to 1 MiB for speed).
    if input.video_payload.len() <= (1 << 20) {
        let mut encoded = encode_len_prefixed(&input.video_payload);
        let decoded = take_len_prefixed(&mut encoded).expect("round-trip len-prefixed frame");
        assert_eq!(decoded, input.video_payload);
        assert!(encoded.is_empty());

        let vframe = encode_video_frame(input.video_tag, &input.video_payload);
        let (tag, payload, consumed) = decode_video_frame(&vframe).expect("round-trip video frame");
        assert_eq!(tag, input.video_tag);
        assert_eq!(payload, input.video_payload.as_slice());
        assert_eq!(consumed, vframe.len());
    }

    // 3. Arbitrary `serve-sim` video stream decoding must stay in bounds.
    let mut slice = input.raw_stream.as_slice();
    while let Some((_tag, _payload, consumed)) = decode_video_frame(slice) {
        assert!(consumed > 0 && consumed <= slice.len());
        slice = &slice[consumed..];
    }

    // 4. Arbitrary interactive input frame parsing & Android command translation.
    let mut touch_start = None;
    if let Some(ev) = parse_input_frame(&input.input_frame) {
        let _ = translate_android_input(&ev, input.width, input.height, &mut touch_start);
    }
    let _ = hid_usage_to_android_keycode(input.hid_usage);
});
