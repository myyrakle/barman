//! Integer option checkers of `barman.utils` (`check_positive`,
//! `check_non_negative`) and Python `int(str)` for the accepted subset.

/// Python `int(value)` for ASCII input: surrounding whitespace, optional sign,
/// digits with single underscores between them. Saturates at the `i128` range.
pub fn py_int(value: &str) -> Option<i128> {
    let t = value.trim();
    let (neg, digits) = match t.strip_prefix('-') {
        Some(d) => (true, d),
        None => (false, t.strip_prefix('+').unwrap_or(t)),
    };
    if digits.is_empty() || digits.starts_with('_') || digits.ends_with('_') || digits.contains("__") {
        return None;
    }
    let mut v: i128 = 0;
    for c in digits.chars().filter(|c| *c != '_') {
        if !c.is_ascii_digit() {
            return None;
        }
        v = v.saturating_mul(10).saturating_add(i128::from(c as u8 - b'0'));
    }
    Some(if neg { -v } else { v })
}

fn saturate(v: i128) -> i64 {
    v.clamp(i128::from(i64::MIN), i128::from(i64::MAX)) as i64
}

/// `utils.check_positive` (saturates at `i64::MAX`).
pub fn check_positive(value: &str) -> Result<i64, String> {
    let n = py_int(value).ok_or_else(|| format!("'{value}' is not a valid input"))?;
    if n < 1 {
        return Err(format!("'{value}' is not a valid positive integer"));
    }
    Ok(saturate(n))
}

/// `utils.check_non_negative` (saturates at `i64::MAX`).
pub fn check_non_negative(value: &str) -> Result<i64, String> {
    match py_int(value) {
        Some(n) if n >= 0 => Ok(saturate(n)),
        _ => Err(format!("'{value}' is not a valid non negative integer")),
    }
}

/// argparse `type=int`.
pub fn check_int(value: &str) -> Result<i128, String> {
    py_int(value).ok_or_else(|| format!("invalid int value: '{value}'"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ints_like_python() {
        assert_eq!(py_int(" 5 "), Some(5));
        assert_eq!(py_int("+1_000"), Some(1000));
        assert_eq!(py_int("-3"), Some(-3));
        assert_eq!(py_int("1__0"), None);
        assert_eq!(py_int("_1"), None);
        assert_eq!(py_int("1.0"), None);
        assert_eq!(py_int(""), None);
        assert_eq!(py_int("-"), None);
        assert_eq!(py_int("٣"), None);
        assert_eq!(py_int("99999999999999999999999999999999999999999"), Some(i128::MAX));
    }

    #[test]
    fn checkers() {
        assert_eq!(check_positive("3"), Ok(3));
        assert_eq!(check_positive(" +2_0 "), Ok(20));
        assert_eq!(check_positive("0"), Err("'0' is not a valid positive integer".into()));
        assert_eq!(check_positive("-1"), Err("'-1' is not a valid positive integer".into()));
        assert_eq!(check_positive("x"), Err("'x' is not a valid input".into()));
        assert_eq!(check_positive("1".repeat(40).as_str()), Ok(i64::MAX));
        assert_eq!(check_non_negative("0"), Ok(0));
        assert_eq!(check_non_negative("-1"), Err("'-1' is not a valid non negative integer".into()));
        assert_eq!(check_non_negative("x"), Err("'x' is not a valid non negative integer".into()));
        assert_eq!(check_int("-7"), Ok(-7));
        assert_eq!(check_int("y"), Err("invalid int value: 'y'".into()));
    }
}
