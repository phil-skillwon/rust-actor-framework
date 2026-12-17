#![cfg(feature = "macros")]

#[test]
fn protocol_derive_compile_fail_cases() {
    let t = trybuild::TestCases::new();
    t.compile_fail("tests/compile_fail/*.rs");
}
