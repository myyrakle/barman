//! Python literal generator (`repr`) and parser (`ast.literal_eval` subset).
//!
//! `backup.info` stores some fields as CPython `repr()` text that barman reads
//! back with `ast.literal_eval`. This module reproduces CPython's `repr` byte
//! for byte for the value types barman stores (None, bool, int, float, str,
//! list, tuple, dict) and parses what `ast.literal_eval` accepts for them.
//!
//! Deliberate limits (all rejected with an error): ints outside `i64`,
//! complex/bytes/set/ellipsis literals, raw (`r''`) strings, `\N{...}` escapes
//! and `\uD800`-style lone surrogates (not representable in a Rust `String`).
//! Barman 3.21 never stores datetime/timedelta in these fields (`copy_stats`
//! holds only floats/ints/str-keyed dicts), so there is no datetime variant.

use std::fmt::Write as _;

use unicode_properties::{GeneralCategory, UnicodeGeneralCategory};

#[derive(Debug, Clone, PartialEq)]
pub enum PyValue {
    None,
    Bool(bool),
    Int(i64),
    Float(f64),
    Str(String),
    List(Vec<PyValue>),
    Tuple(Vec<PyValue>),
    /// Insertion-ordered key/value pairs.
    Dict(Vec<(PyValue, PyValue)>),
}

#[derive(Debug, thiserror::Error)]
#[error("invalid Python literal at offset {pos}: {msg}")]
pub struct ParseError {
    pub pos: usize,
    pub msg: String,
}

pub type Result<T> = std::result::Result<T, ParseError>;

// ---------------------------------------------------------------- repr

/// CPython 3 `repr()` of the value.
pub fn repr(v: &PyValue) -> String {
    let mut out = String::new();
    write_repr(v, &mut out);
    out
}

fn write_repr(v: &PyValue, out: &mut String) {
    match v {
        PyValue::None => out.push_str("None"),
        PyValue::Bool(true) => out.push_str("True"),
        PyValue::Bool(false) => out.push_str("False"),
        PyValue::Int(i) => {
            let _ = write!(out, "{i}");
        }
        PyValue::Float(f) => out.push_str(&float_repr(*f)),
        PyValue::Str(s) => str_repr(s, out),
        PyValue::List(items) => {
            out.push('[');
            write_seq(items, out);
            out.push(']');
        }
        PyValue::Tuple(items) => {
            out.push('(');
            write_seq(items, out);
            if items.len() == 1 {
                out.push(',');
            }
            out.push(')');
        }
        PyValue::Dict(items) => {
            out.push('{');
            for (i, (k, val)) in items.iter().enumerate() {
                if i > 0 {
                    out.push_str(", ");
                }
                write_repr(k, out);
                out.push_str(": ");
                write_repr(val, out);
            }
            out.push('}');
        }
    }
}

fn write_seq(items: &[PyValue], out: &mut String) {
    for (i, it) in items.iter().enumerate() {
        if i > 0 {
            out.push_str(", ");
        }
        write_repr(it, out);
    }
}

/// `float.__repr__`: shortest round-trip digits, laid out with CPython rules
/// (fixed notation for -4 <= exp10 < 16, otherwise `d.ddde+XX`).
pub fn float_repr(f: f64) -> String {
    if f.is_nan() {
        return "nan".into();
    }
    if f.is_infinite() {
        return if f < 0.0 { "-inf".into() } else { "inf".into() };
    }
    let mut out = String::new();
    if f.is_sign_negative() {
        out.push('-');
    }
    // Rust's `{:e}` yields the shortest round-trip digits: "1.5e-7", "1e16".
    let sci = format!("{:e}", f.abs());
    let (mant, exp) = sci.split_once('e').expect("exp form");
    let exp: i32 = exp.parse().expect("exp");
    let digits: String = mant.chars().filter(|c| *c != '.').collect();
    let n = digits.len() as i32;
    let decpt = exp + 1;
    if (-4..16).contains(&exp) {
        if decpt <= 0 {
            out.push_str("0.");
            out.extend(std::iter::repeat_n('0', (-decpt) as usize));
            out.push_str(&digits);
        } else if n <= decpt {
            out.push_str(&digits);
            out.extend(std::iter::repeat_n('0', (decpt - n) as usize));
            out.push_str(".0");
        } else {
            out.push_str(&digits[..decpt as usize]);
            out.push('.');
            out.push_str(&digits[decpt as usize..]);
        }
    } else {
        out.push_str(&digits[..1]);
        if n > 1 {
            out.push('.');
            out.push_str(&digits[1..]);
        }
        let _ = write!(out, "e{}{:02}", if exp < 0 { '-' } else { '+' }, exp.abs());
    }
    out
}

/// `str.isprintable` for a single char (CPython: not Cc/Cf/Cs/Co/Cn/Zl/Zp/Zs, space allowed).
fn is_printable(c: char) -> bool {
    if c == ' ' {
        return true;
    }
    !matches!(
        c.general_category(),
        GeneralCategory::Control
            | GeneralCategory::Format
            | GeneralCategory::Surrogate
            | GeneralCategory::PrivateUse
            | GeneralCategory::Unassigned
            | GeneralCategory::LineSeparator
            | GeneralCategory::ParagraphSeparator
            | GeneralCategory::SpaceSeparator
    )
}

/// `str.__repr__`.
fn str_repr(s: &str, out: &mut String) {
    let quote = if s.contains('\'') && !s.contains('"') { '"' } else { '\'' };
    out.push(quote);
    for c in s.chars() {
        match c {
            '\\' => out.push_str("\\\\"),
            '\t' => out.push_str("\\t"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            c if c == quote => {
                out.push('\\');
                out.push(c);
            }
            c if (c as u32) < 0x20 || c as u32 == 0x7f => {
                let _ = write!(out, "\\x{:02x}", c as u32);
            }
            c if c.is_ascii() => out.push(c),
            c if is_printable(c) => out.push(c),
            c => {
                let u = c as u32;
                if u <= 0xff {
                    let _ = write!(out, "\\x{u:02x}");
                } else if u <= 0xffff {
                    let _ = write!(out, "\\u{u:04x}");
                } else {
                    let _ = write!(out, "\\U{u:08x}");
                }
            }
        }
    }
    out.push(quote);
}

// ---------------------------------------------------------------- parse

const MAX_DEPTH: usize = 200;

/// Parse the text like `ast.literal_eval` (for the supported value types).
pub fn parse(s: &str) -> Result<PyValue> {
    let mut p = Parser { s, pos: 0 };
    p.skip_ws();
    let v = p.value(0)?;
    p.skip_ws();
    if p.pos != s.len() {
        return Err(p.err("unexpected trailing input"));
    }
    Ok(v)
}

struct Parser<'a> {
    s: &'a str,
    pos: usize,
}

impl<'a> Parser<'a> {
    fn err(&self, msg: &str) -> ParseError {
        ParseError { pos: self.pos, msg: msg.to_string() }
    }

    fn peek(&self) -> Option<char> {
        self.s[self.pos..].chars().next()
    }

    fn rest(&self) -> &'a str {
        &self.s[self.pos..]
    }

    fn bump(&mut self) -> Option<char> {
        let c = self.peek()?;
        self.pos += c.len_utf8();
        Some(c)
    }

    /// Whitespace, `#` comments and backslash line continuations.
    fn skip_ws(&mut self) {
        loop {
            match self.peek() {
                Some(' ' | '\t' | '\n' | '\r' | '\x0c') => {
                    self.pos += 1;
                }
                Some('#') => {
                    while let Some(c) = self.peek() {
                        if c == '\n' {
                            break;
                        }
                        self.pos += c.len_utf8();
                    }
                }
                Some('\\') if self.rest().starts_with("\\\n") => self.pos += 2,
                Some('\\') if self.rest().starts_with("\\\r\n") => self.pos += 3,
                _ => break,
            }
        }
    }

    fn value(&mut self, depth: usize) -> Result<PyValue> {
        if depth > MAX_DEPTH {
            return Err(self.err("nesting too deep"));
        }
        match self.peek() {
            None => Err(self.err("unexpected end of input")),
            Some('[') => {
                self.pos += 1;
                Ok(PyValue::List(self.items(']', depth)?))
            }
            Some('(') => {
                self.pos += 1;
                self.paren(depth)
            }
            Some('{') => {
                self.pos += 1;
                self.dict(depth)
            }
            Some('\'' | '"') => self.strings(),
            Some('u' | 'U') if matches!(self.s[self.pos + 1..].chars().next(), Some('\'' | '"')) => {
                self.strings()
            }
            Some(c) if c.is_ascii_digit() || c == '.' => self.number(false),
            Some(c @ ('-' | '+')) => {
                self.pos += 1;
                self.skip_ws();
                match self.peek() {
                    Some(d) if d.is_ascii_digit() || d == '.' => self.number(c == '-'),
                    _ => Err(self.err("sign must precede a number")),
                }
            }
            Some(c) if c.is_ascii_alphabetic() || c == '_' => {
                let start = self.pos;
                while matches!(self.peek(), Some(c) if c.is_ascii_alphanumeric() || c == '_') {
                    self.pos += 1;
                }
                match &self.s[start..self.pos] {
                    "None" => Ok(PyValue::None),
                    "True" => Ok(PyValue::Bool(true)),
                    "False" => Ok(PyValue::Bool(false)),
                    // A bare name or call (e.g. `datetime.datetime(...)`) is not a literal.
                    _ => {
                        self.pos = start;
                        Err(self.err("not a literal name"))
                    }
                }
            }
            Some(_) => Err(self.err("unexpected character")),
        }
    }

    /// Comma separated items up to `close`, trailing comma allowed.
    fn items(&mut self, close: char, depth: usize) -> Result<Vec<PyValue>> {
        let mut v = Vec::new();
        loop {
            self.skip_ws();
            if self.peek() == Some(close) {
                self.pos += 1;
                return Ok(v);
            }
            v.push(self.value(depth + 1)?);
            self.skip_ws();
            match self.bump() {
                Some(',') => {}
                Some(c) if c == close => return Ok(v),
                _ => return Err(self.err("expected ',' or closing bracket")),
            }
        }
    }

    /// After `(`: empty tuple, parenthesised value, or tuple.
    fn paren(&mut self, depth: usize) -> Result<PyValue> {
        self.skip_ws();
        if self.peek() == Some(')') {
            self.pos += 1;
            return Ok(PyValue::Tuple(vec![]));
        }
        let first = self.value(depth + 1)?;
        self.skip_ws();
        match self.bump() {
            Some(')') => Ok(first),
            Some(',') => {
                let mut v = vec![first];
                v.extend(self.items(')', depth)?);
                Ok(PyValue::Tuple(v))
            }
            _ => Err(self.err("expected ',' or ')'")),
        }
    }

    fn dict(&mut self, depth: usize) -> Result<PyValue> {
        let mut v = Vec::new();
        loop {
            self.skip_ws();
            if self.peek() == Some('}') {
                self.pos += 1;
                return Ok(PyValue::Dict(v));
            }
            let k = self.value(depth + 1)?;
            self.skip_ws();
            if self.bump() != Some(':') {
                return Err(self.err("expected ':' (sets are not supported)"));
            }
            self.skip_ws();
            let val = self.value(depth + 1)?;
            v.push((k, val));
            self.skip_ws();
            match self.bump() {
                Some(',') => {}
                Some('}') => return Ok(PyValue::Dict(v)),
                _ => return Err(self.err("expected ',' or '}'")),
            }
        }
    }

    // ---- strings

    /// One or more adjacent string literals (implicit concatenation).
    fn strings(&mut self) -> Result<PyValue> {
        let mut out = String::new();
        loop {
            self.string_into(&mut out)?;
            let save = self.pos;
            self.skip_ws();
            match self.peek() {
                Some('\'' | '"') => {}
                Some('u' | 'U') if matches!(self.s[self.pos + 1..].chars().next(), Some('\'' | '"')) => {}
                _ => {
                    self.pos = save;
                    return Ok(PyValue::Str(out));
                }
            }
        }
    }

    fn string_into(&mut self, out: &mut String) -> Result<()> {
        if matches!(self.peek(), Some('u' | 'U')) {
            self.pos += 1;
        }
        let q = self.bump().ok_or_else(|| self.err("expected string"))?;
        let triple = self.rest().starts_with([q, q].iter().collect::<String>().as_str());
        if triple {
            self.pos += 2;
        }
        loop {
            let c = self.bump().ok_or_else(|| self.err("unterminated string"))?;
            if c == q {
                if !triple {
                    return Ok(());
                }
                if self.rest().starts_with([q, q].iter().collect::<String>().as_str()) {
                    self.pos += 2;
                    return Ok(());
                }
                out.push(c);
            } else if c == '\\' {
                self.escape(out)?;
            } else if (c == '\n' || c == '\r') && !triple {
                return Err(self.err("newline in single-quoted string"));
            } else {
                out.push(c);
            }
        }
    }

    fn hex(&mut self, n: usize) -> Result<u32> {
        let r = self.rest();
        if r.len() < n || !r.is_char_boundary(n) || !r[..n].chars().all(|c| c.is_ascii_hexdigit()) {
            return Err(self.err("bad hex escape"));
        }
        let v = u32::from_str_radix(&r[..n], 16).unwrap();
        self.pos += n;
        Ok(v)
    }

    fn escape(&mut self, out: &mut String) -> Result<()> {
        let c = self.bump().ok_or_else(|| self.err("unterminated escape"))?;
        let ch = match c {
            '\n' => return Ok(()),
            '\r' => {
                if self.peek() == Some('\n') {
                    self.pos += 1;
                }
                return Ok(());
            }
            '\\' => '\\',
            '\'' => '\'',
            '"' => '"',
            'a' => '\x07',
            'b' => '\x08',
            'f' => '\x0c',
            'n' => '\n',
            'r' => '\r',
            't' => '\t',
            'v' => '\x0b',
            '0'..='7' => {
                let mut v = c.to_digit(8).unwrap();
                for _ in 0..2 {
                    match self.peek().and_then(|d| d.to_digit(8)) {
                        Some(d) => {
                            v = v * 8 + d;
                            self.pos += 1;
                        }
                        None => break,
                    }
                }
                char::from_u32(v).unwrap()
            }
            'x' => char::from_u32(self.hex(2)?).unwrap(),
            'u' => {
                let v = self.hex(4)?;
                char::from_u32(v).ok_or_else(|| self.err("surrogate escape unsupported"))?
            }
            'U' => {
                let v = self.hex(8)?;
                char::from_u32(v).ok_or_else(|| self.err("invalid code point"))?
            }
            'N' => return Err(self.err("\\N{...} escapes unsupported")),
            other => {
                // Unknown escape: Python keeps the backslash.
                out.push('\\');
                other
            }
        };
        out.push(ch);
        Ok(())
    }

    // ---- numbers

    fn number(&mut self, neg: bool) -> Result<PyValue> {
        let start = self.pos;
        let b = self.s.as_bytes();
        let is_radix = b[start] == b'0' && matches!(b.get(start + 1), Some(b'x' | b'X' | b'o' | b'O' | b'b' | b'B'));
        while matches!(self.peek(), Some(c) if c.is_ascii_alphanumeric() || c == '_' || c == '.') {
            self.pos += 1;
            // exponent sign: `1e+5` / `1E-5` (not for hex, where e is a digit)
            if !is_radix
                && matches!(self.s.as_bytes()[self.pos - 1], b'e' | b'E')
                && matches!(self.peek(), Some('+' | '-'))
                && matches!(self.s.as_bytes().get(self.pos + 1), Some(d) if d.is_ascii_digit())
            {
                self.pos += 1;
            }
        }
        let tok = &self.s[start..self.pos];
        let bad = |p: &Self| p.err("invalid number");
        if is_radix {
            let radix = match tok.as_bytes()[1] | 0x20 {
                b'x' => 16,
                b'o' => 8,
                _ => 2,
            };
            let digits = &tok[2..];
            let digits = digits.strip_prefix('_').unwrap_or(digits);
            let clean = strip_underscores(digits, |c| c.is_digit(radix)).ok_or_else(|| bad(self))?;
            let v = i64::from_str_radix(&clean, radix).map_err(|_| self.err("int out of i64 range"))?;
            return Ok(PyValue::Int(if neg { -v } else { v }));
        }
        let is_float = tok.contains(['.', 'e', 'E']);
        if is_float {
            if !valid_float(tok) {
                return Err(bad(self));
            }
            let clean: String = tok.chars().filter(|c| *c != '_').collect();
            let f: f64 = clean.parse().map_err(|_| bad(self))?;
            Ok(PyValue::Float(if neg { -f } else { f }))
        } else {
            let clean = strip_underscores(tok, |c| c.is_ascii_digit()).ok_or_else(|| bad(self))?;
            if clean.len() > 1 && clean.starts_with('0') && clean.chars().any(|c| c != '0') {
                return Err(bad(self));
            }
            let v: i64 = if neg {
                format!("-{clean}").parse()
            } else {
                clean.parse()
            }
            .map_err(|_| self.err("int out of i64 range"))?;
            Ok(PyValue::Int(v))
        }
    }
}

/// Validates single underscores strictly between digits; returns digits only.
fn strip_underscores(s: &str, is_digit: impl Fn(char) -> bool) -> Option<String> {
    if s.is_empty() {
        return None;
    }
    let mut out = String::new();
    let mut prev_us = true; // leading underscore not allowed
    for c in s.chars() {
        if c == '_' {
            if prev_us {
                return None;
            }
            prev_us = true;
        } else if is_digit(c) {
            out.push(c);
            prev_us = false;
        } else {
            return None;
        }
    }
    if prev_us {
        None
    } else {
        Some(out)
    }
}

/// Decimal float grammar: `digits [. [digits]] | . digits`, optional `e[+-]digits`.
fn valid_float(t: &str) -> bool {
    let (m, e) = match t.find(['e', 'E']) {
        Some(i) => (&t[..i], Some(&t[i + 1..])),
        None => (t, None),
    };
    if let Some(e) = e {
        let e = e.strip_prefix(['+', '-']).unwrap_or(e);
        if strip_underscores(e, |c| c.is_ascii_digit()).is_none() {
            return false;
        }
    }
    let digits = |x: &str| strip_underscores(x, |c| c.is_ascii_digit()).is_some();
    match m.split_once('.') {
        Some((i, f)) => (digits(i) || i.is_empty()) && (digits(f) || f.is_empty()) && !(i.is_empty() && f.is_empty()),
        None => digits(m),
    }
}
