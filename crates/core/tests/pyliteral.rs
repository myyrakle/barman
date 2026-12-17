//! Compatibility of `pyliteral` with CPython `repr` / `ast.literal_eval`.
//! Fixtures come from tests/compat/oracle/gen_pyrepr.py (real CPython).
use barman_cloud_core::pyliteral::{parse, repr, PyValue};
use serde_json::Value as J;

fn from_tagged(j: &J) -> PyValue {
    match j {
        J::Null => PyValue::None,
        J::Bool(b) => PyValue::Bool(*b),
        J::Object(m) => {
            let (k, v) = m.iter().next().expect("tag");
            match k.as_str() {
                "int" => PyValue::Int(v.as_str().unwrap().parse().expect("i64")),
                "float" => PyValue::Float(f64::from_bits(
                    u64::from_str_radix(v.as_str().unwrap(), 16).unwrap(),
                )),
                "str" => PyValue::Str(v.as_str().unwrap().to_string()),
                "list" => PyValue::List(v.as_array().unwrap().iter().map(from_tagged).collect()),
                "tuple" => PyValue::Tuple(v.as_array().unwrap().iter().map(from_tagged).collect()),
                "dict" => PyValue::Dict(
                    v.as_array()
                        .unwrap()
                        .iter()
                        .map(|p| (from_tagged(&p[0]), from_tagged(&p[1])))
                        .collect(),
                ),
                other => panic!("unknown tag {other}"),
            }
        }
        other => panic!("bad fixture node {other}"),
    }
}

/// Structural equality that compares floats bitwise (NaN, -0.0 safe).
fn same(a: &PyValue, b: &PyValue) -> bool {
    use PyValue::*;
    match (a, b) {
        (None, None) => true,
        (Bool(x), Bool(y)) => x == y,
        (Int(x), Int(y)) => x == y,
        (Float(x), Float(y)) => x.to_bits() == y.to_bits(),
        (Str(x), Str(y)) => x == y,
        (List(x), List(y)) | (Tuple(x), Tuple(y)) => {
            x.len() == y.len() && x.iter().zip(y).all(|(p, q)| same(p, q))
        }
        (Dict(x), Dict(y)) => {
            x.len() == y.len()
                && x.iter().zip(y).all(|((k1, v1), (k2, v2))| same(k1, k2) && same(v1, v2))
        }
        _ => false,
    }
}

fn fixture() -> J {
    let p = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/pyrepr/cases.json");
    serde_json::from_str(&std::fs::read_to_string(p).unwrap()).unwrap()
}

#[test]
fn pyrepr_matches_python() {
    let fx = fixture();
    let cases = fx["cases"].as_array().unwrap();
    assert!(cases.len() > 100);
    let mut failures = vec![];
    for c in cases {
        let name = c["name"].as_str().unwrap();
        let value = from_tagged(&c["value"]);
        let expected = c["repr"].as_str().unwrap();
        let got = repr(&value);
        if got != expected {
            failures.push(format!("{name}: repr {got:?} != {expected:?}"));
        }
        if let Some(src) = c["src"].as_str() {
            match parse(src) {
                Ok(p) if same(&p, &value) => {}
                Ok(p) => failures.push(format!("{name}: parse({src:?}) = {p:?}, want {value:?}")),
                Err(e) => failures.push(format!("{name}: parse({src:?}) failed: {e}")),
            }
        } else if parse(expected).is_ok() {
            failures.push(format!("{name}: parse({expected:?}) should fail (literal_eval rejects)"));
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

#[test]
fn parse_rejects_invalid_and_unsupported() {
    let fx = fixture();
    let mut failures = vec![];
    for s in fx["reject"].as_array().unwrap() {
        let s = s.as_str().unwrap();
        if let Ok(v) = parse(s) {
            failures.push(format!("{s:?} accepted as {v:?}"));
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

#[test]
fn spec_examples() {
    let v = PyValue::List(vec![PyValue::Tuple(vec![
        PyValue::Str("ts 1".into()),
        PyValue::Int(16390),
        PyValue::Str("/var/lib/pg tbs".into()),
    ])]);
    assert_eq!(repr(&v), "[('ts 1', 16390, '/var/lib/pg tbs')]");
    assert_eq!(repr(&PyValue::None), "None");
    assert_eq!(repr(&PyValue::List(vec![])), "[]");
}
