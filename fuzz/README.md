# RAF Fuzzing Targets (`cargo-fuzz` / libFuzzer)

This standalone workspace houses libFuzzer targets for untrusted network wire
inputs (SPEC §12.2, `engineering/05-testing-strategy.md` §3.5):

- `fuzz_frame_header`: Exercises `FrameHeader::decode_and_validate`, streaming
  `FrameDecoder` (both bulk and fragmented chunk feeds), and
  `WireFrame::decode_raw` across all 17 active `FrameKind` opcodes.
- `fuzz_remote_codec`: Exercises both `BincodeCodec` and handwritten binary
  `WireDecode` / `#[derive(WireCodec)]` / `#[protocol(codec = "raf_binary", remote)]`
  against arbitrary hostile payloads (forged lengths, deep recursion, invalid
  UTF-8, invalid discriminants, truncated `WireActorRef` headers).

## Running Locally

```bash
cd fuzz
cargo +nightly fuzz run fuzz_frame_header -- -max_total_time=1800
cargo +nightly fuzz run fuzz_remote_codec -- -max_total_time=1800
```

All discovered boundary and adversarial seeds are also frozen into the standard
always-on regression suite `tests/wire_fuzz_corpus.rs` (executed on every
`cargo test --features remote` / `cargo test --all-features`).
