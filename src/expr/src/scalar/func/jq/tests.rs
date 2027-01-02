// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use mz_repr::{Row, SqlScalarType, arb_datum_for_scalar, strconv};
use proptest::prelude::*;
use proptest::strategy::Union;

use super::*;

fn run(input: &str, program: &str) -> Result<Option<String>, String> {
    let input: Jsonb = input.parse().unwrap();
    let program = JqProgram::new(program).map_err(|e| format!("jq: {e}"))?;
    program
        .eval(input.as_ref())
        .map(|out| out.map(|out| out.to_string()))
        .map_err(|e| e.to_string())
}

#[mz_ore::test]
#[cfg_attr(miri, ignore)] // too slow
fn jq_eval() {
    assert_eq!(
        run(r#"{"a": [1, 2.5, 3]}"#, ".a | map(. * 2)"),
        Ok(Some("[2,5,6]".into()))
    );
    assert_eq!(
        run(
            r#"{"b": 2, "a": 1}"#,
            r#"to_entries | map(.key) | join(",")"#
        ),
        Ok(Some(r#""a,b""#.into()))
    );
    assert_eq!(
        run(r#"{"x": 123456789012345678901234567890.123}"#, ".x"),
        Ok(Some("123456789012345678901234567890.123".into()))
    );
    assert_eq!(run("[1, 2, 3]", ".[] | select(. > 5)"), Ok(None));
    assert_eq!(
        run("[1, 2, 3]", "[.[] | select(. > 1)]"),
        Ok(Some("[2,3]".into()))
    );
    // Logging filters are kept, as no-ops.
    assert_eq!(run("[1, 2]", "debug"), Ok(Some("[1,2]".into())));
    for (program, error) in [
        (".[]", "jq: program produced more than one value"),
        (". +", "jq: expected term at end of program"),
        (
            r#"import "x" as x; ."#,
            "jq: cannot import x: module loading not supported",
        ),
        (r#"error("boom")"#, r#"jq: "boom""#),
        ("halt_error(3)", "jq: program halted with exit code 3"),
    ] {
        assert_eq!(run("[1, 2]", program), Err(error.into()), "{program}");
    }
}

#[mz_ore::test]
#[cfg_attr(miri, ignore)] // too slow
fn jq_object_lookups_are_deterministic() {
    // A retraction evaluates the program again and has to find the same entry, although
    // every object gets a random hash seed. So at most one key may equal the lookup key
    // (2^53 + 1 must not equal the float 2^53), and equal keys have to hash alike (0 and
    // -0.0). Growing the object rehashes it.
    for (key, found) in [
        ("9007199254740992.0", "a"),
        ("9007199254740993", "b"),
        ("-0.0", "c"),
    ] {
        let program = format!(
            r#"[range(1000)
            | reduce range(4) as $i
                ({{(9007199254740992): "a", (9007199254740993): "b", (0): "c"}}; .["k\($i)"] = $i)
            | .[{key}]] | unique"#
        );
        let found = format!(r#"["{found}"]"#);
        assert_eq!(run("null", &program), Ok(Some(found)), "{key}");
    }
}

#[mz_ore::test]
#[cfg_attr(miri, ignore)] // too slow
fn jq_numbers_are_totally_ordered() {
    // Rust's sort panics on this input if 2^53 + 1 equals the float 2^53 but not the
    // integer 2^53.
    let program = r#"["", null, null, null, null, null, 9007199254740993, 9007199254740994,
        "", "", "", "", null, null, null, null, null, 9007199254740992.0, 9007199254740992,
        "", "", "", "", ""] | sort | map(numbers)"#;
    let sorted = "[9007199254740992,9007199254740992,9007199254740993,9007199254740994]";
    assert_eq!(run("null", program), Ok(Some(sorted.into())));
}

#[mz_ore::test]
#[cfg_attr(miri, ignore)] // too slow
fn jq_range_ends_when_step_rounds_away() {
    // 2^53 + 1.0 rounds back to 2^53, which is below both upper bounds.
    let program = "[limit(3; range(9007199254740992; 9007199254740993, 9007199254740994; 1.0))]";
    let twice = "[9007199254740992,9007199254740992]";
    assert_eq!(run("null", program), Ok(Some(twice.into())));
}

#[mz_ore::test]
#[cfg_attr(miri, ignore)] // too slow
fn jq_nan_sign_is_hidden() {
    // `0 / 0` is a negative NaN on x86-64 and a positive one on ARM64.
    let program = "[nan, -nan, infinite - infinite] | map(copysign(1; .))";
    assert_eq!(run("null", program), Ok(Some("[1,1,1]".into())));
}

#[mz_ore::test]
#[cfg_attr(miri, ignore)] // too slow
fn jq_withheld_filters_are_undefined() {
    let calls = [
        ("env", "env/0"),
        ("now", "now/0"),
        ("localtime", "localtime/0"),
        (r#"strflocaltime("%H")"#, "strflocaltime/1"),
        ("input", "input/0"),
        ("inputs", "inputs/0"),
        (r#"strptime("%H")"#, "strptime/1"),
    ];
    // The logging filters are withheld and then defined again as no-ops.
    let silenced = ["debug_empty", "stderr_empty"];
    let mut covered: Vec<_> = calls
        .iter()
        .map(|(_, name)| name.split('/').next().unwrap())
        .chain(silenced)
        .collect();
    covered.sort();
    let mut withheld = WITHHELD.to_vec();
    withheld.sort();
    assert_eq!(covered, withheld);

    for (program, name) in calls {
        assert_eq!(
            compile(program).err(),
            Some(format!("undefined filter {name}")),
            "{program}"
        );
    }
    assert!(compile("$ENV").is_err());
}

/// Programs of the maximum length whose nesting uses the most stack per byte
/// in jaq's loader and compiler.
#[mz_ore::test]
#[cfg_attr(miri, ignore)] // too slow
fn jq_deeply_nested_programs_compile() {
    let fill = |open: &str, close: &str| {
        let n = (MAX_PROGRAM_LEN - 1) / (open.len() + close.len());
        format!("{}.{}", open.repeat(n), close.repeat(n))
    };
    for program in [
        fill("-", ""),
        fill("(", ")"),
        fill(".[", "]"),
        fill("{a:", "}"),
    ] {
        assert!(program.len() <= MAX_PROGRAM_LEN);
        assert!(compile(&program).is_ok(), "{}", &program[..20]);
    }
    let long = format!("{}.", " ".repeat(MAX_PROGRAM_LEN));
    assert_eq!(
        compile(&long).err(),
        Some(format!(
            "program is {} bytes, more than the maximum of {MAX_PROGRAM_LEN}",
            MAX_PROGRAM_LEN + 1
        ))
    );
}

fn arb_jsonb() -> impl Strategy<Value = Jsonb> {
    arb_datum_for_scalar(SqlScalarType::Jsonb)
        .prop_map(|d| Jsonb::from_row(Row::pack_slice(&[Datum::from(&d)])))
}

/// Numbers in the full `numeric` range, including negatives, which
/// [`arb_jsonb`] does not generate.
fn arb_numeric_jsonb() -> impl Strategy<Value = Jsonb> {
    (any::<i128>(), -45i32..45).prop_filter_map("out of numeric range", |(m, e)| {
        let n = strconv::parse_numeric(&format!("{m}e{e}")).ok()?;
        Some(Jsonb::from_row(Row::pack_slice(&[Datum::Numeric(n)])))
    })
}

fn arb_input() -> impl Strategy<Value = Jsonb> {
    Union::new([arb_jsonb().boxed(), arb_numeric_jsonb().boxed()])
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(1000))]

    #[mz_ore::test]
    #[cfg_attr(miri, ignore)] // too slow
    fn jq_identity_roundtrip(input in arb_input()) {
        let program = JqProgram::new(".").expect("valid program");
        prop_assert_eq!(program.eval(input.as_ref()), Ok(Some(input)));
    }
}

#[mz_ore::test]
fn jq_to_val_numbers() {
    let num = |text: &str| {
        let input: Jsonb = text.parse().unwrap();
        match to_val(input.as_ref().into_datum()) {
            Val::Num(n) => n,
            other => panic!("{text}: {other:?}"),
        }
    };
    assert!(matches!(num("-3"), Num::Int(-3)));
    assert!(matches!(
        num("123456789012345678901234567890"),
        Num::BigInt(_)
    ));
    // Decimals keep their text until arithmetic needs a float.
    assert!(matches!(num("2.5"), Num::Dec(d) if d.as_str() == "2.5"));
}

#[mz_ore::test]
#[cfg_attr(miri, ignore)] // too slow
fn jq_output_must_be_json() {
    for program in ["nan", "infinite", r#""x" | tobytes"#, "{(1): 2}"] {
        let err = run("null", program).expect_err(program);
        assert!(
            err.starts_with("jq: output is not JSON"),
            "{program}: {err}"
        );
    }
    // Invalid UTF-8 is replaced. Keys that are equal after replacement keep
    // the last value, as `jsonb` text parsing does.
    let split =
        r#"{("é" | tobytes | .[0:1] | tostring): 1, ("é" | tobytes | .[1:2] | tostring): 2}"#;
    assert_eq!(run("null", split), Ok(Some("{\"\u{fffd}\":2}".into())));
}
