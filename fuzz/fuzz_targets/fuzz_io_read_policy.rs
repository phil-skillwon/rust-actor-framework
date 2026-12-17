#![no_main]

use bytes::BytesMut;
use libfuzzer_sys::fuzz_target;
use raf::internal::extract_frame_for_fuzz;
use raf::io::{LengthEndian, ReadPolicy};

fn policy_from_selector(sel: u8, param_a: u8, param_b: u8) -> ReadPolicy {
    match sel & 0x03 {
        0 => ReadPolicy::AtMost(usize::from(param_a)),
        1 => ReadPolicy::Exactly(usize::from(param_a)),
        2 => ReadPolicy::AtLeast(usize::from(param_a)),
        _ => {
            let header_bytes = match (sel >> 2) & 0x03 {
                0 => 2,
                1 => 4,
                2 => 8,
                _ => param_a, // deliberately test malformed widths too
            };
            let endian = if (sel & 0x10) != 0 {
                LengthEndian::Big
            } else {
                LengthEndian::Little
            };
            let include_header = (sel & 0x20) != 0;
            let max_frame_len = usize::from(param_b) * 16;
            ReadPolicy::LengthPrefixed {
                header_bytes,
                max_frame_len,
                endian,
                include_header,
            }
        }
    }
}

fuzz_target!(|data: &[u8]| {
    if data.len() < 4 {
        return;
    }

    // 1. Feed bytes in adversarial variable chunks and dynamically switch
    //    `ReadPolicy` mid-stream (simulating `ReadControlHandle::configure_read`).
    let mut policy = policy_from_selector(data[0], data[1], data[2]);
    let mut buf = BytesMut::with_capacity(64);
    let mut pos = 3usize;
    let mut step = 0usize;

    while pos < data.len() && step < 128 {
        step += 1;
        let ctrl = data[pos];
        pos += 1;

        // Occasionally mutate `ReadPolicy` dynamically mid-stream.
        if (ctrl & 0x80) != 0 && pos + 2 < data.len() {
            policy = policy_from_selector(data[pos], data[pos + 1], data[pos + 2]);
            pos += 3;
            continue;
        }

        let chunk_len = usize::from(ctrl & 0x3F).max(1).min(data.len() - pos);
        let end = pos + chunk_len;
        buf.extend_from_slice(&data[pos..end]);
        pos = end;

        // Drain all complete frames under current policy without ever panicking or OOMing.
        let mut extracted_this_chunk = 0usize;
        while extracted_this_chunk < 64 {
            extracted_this_chunk += 1;
            match extract_frame_for_fuzz(&mut buf, policy) {
                Ok(Some(frame)) => {
                    if let ReadPolicy::LengthPrefixed {
                        header_bytes,
                        max_frame_len,
                        include_header,
                        ..
                    } = policy
                    {
                        let limit = if include_header {
                            max_frame_len.saturating_add(usize::from(header_bytes))
                        } else {
                            max_frame_len
                        };
                        assert!(frame.len() <= limit);
                    }
                }
                Ok(None) => break,
                Err(_) => {
                    // Terminal FrameTooLarge / malformed header: clear and stop cleanly.
                    buf.clear();
                    return;
                }
            }
        }
    }
});
