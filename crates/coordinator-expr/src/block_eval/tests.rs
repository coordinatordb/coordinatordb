use super::json_template::{json_slots_are_value_invariant, parse_json_int_template};
use super::*;

#[test]
fn json_slots_reject_unicode_escape_overlap() {
    // `{"a":"\uD000"}` with slot at byte 9..10 (the digit inside `\uD_00`).
    // Probes `0` (`\uD000`) and `42` (`\uD4200`) are valid JSON, while runtime
    // value `8` produces illegal lone surrogate `\uD800`.
    let probe = br#"{"a":"\uD000"}"#;
    assert!(!json_slots_are_value_invariant(probe, &[(9, 10, true)]));

    // A slot immediately *after* a complete `\u0041` escape is safe.
    let after_escape = br#"{"a":"\u00410"}"#;
    assert!(json_slots_are_value_invariant(
        after_escape,
        &[(12, 13, true)]
    ));
}

#[test]
fn parse_json_int_template_rejects_invalid_utf8_keys() {
    let bad_key = EvalExpr::Concat {
        left: Box::new(EvalExpr::Literal(Value::String(
            vec![b'{', b'"', 0xff, b'"', b':'].into_boxed_slice(),
        ))),
        right: Box::new(EvalExpr::Literal(Value::String(
            b"{}}".to_vec().into_boxed_slice(),
        ))),
    };
    assert!(parse_json_int_template(&bad_key).is_none());

    let valid_utf8_key = EvalExpr::Literal(Value::String(
        "{\"ключ\":{}}".as_bytes().to_vec().into_boxed_slice(),
    ));
    assert!(parse_json_int_template(&valid_utf8_key).is_some());
}
