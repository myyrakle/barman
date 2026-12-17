#!/usr/bin/env python
"""Generate crates/core/tests/fixtures/pyrepr/cases.json from real CPython.

Run: tests/compat/oracle/venv/bin/python tests/compat/oracle/gen_pyrepr.py

Each case: {"name", "src", "value", "repr"}; "value" is a tagged tree:
  null | bool | {"int": "<dec>"} | {"float": "<f64 bits hex>"} | {"str": s}
  | {"list": [...]} | {"tuple": [...]} | {"dict": [[k, v], ...]}
"src" is text the Rust parser must accept (null = parser must NOT accept it,
e.g. repr(inf), which ast.literal_eval rejects).  "repr" is CPython repr(value).
"reject" lists inputs that must raise in Rust (ast.literal_eval raises, or the
type is outside the supported subset).
"""
import ast, json, math, os, struct, sys

def tag(v):
    if v is None or isinstance(v, bool):
        return v
    if isinstance(v, int):
        return {"int": str(v)}
    if isinstance(v, float):
        return {"float": "%016x" % struct.unpack(">Q", struct.pack(">d", v))[0]}
    if isinstance(v, str):
        return {"str": v}
    if isinstance(v, list):
        return {"list": [tag(x) for x in v]}
    if isinstance(v, tuple):
        return {"tuple": [tag(x) for x in v]}
    if isinstance(v, dict):
        return {"dict": [[tag(k), tag(x)] for k, x in v.items()]}
    raise TypeError(type(v))

cases = []
def add(name, v, parse=True):
    r = repr(v)
    if parse:
        back = ast.literal_eval(r)
        assert tag(back) == tag(v), name
    cases.append({"name": name, "src": r if parse else None, "value": tag(v), "repr": r})

def add_src(name, src):
    v = ast.literal_eval(src)
    cases.append({"name": name, "src": src, "value": tag(v), "repr": repr(v)})

# --- realistic stored fields
add("none", None)
add("true", True)
add("false", False)
add("empty_list", [])
add("empty_tuple", ())
add("empty_dict", {})
add("one_tuple", (1,))
add("tablespaces", [("ts 1", 16390, "/var/lib/pg tbs")])
add("tablespaces_two", [("a", 16390, "/x"), ("b", 16391, "/y")])
add("copy_stats", {"total_time": 12.5, "number_of_workers": 4, "analysis_time": 0,
                   "analysis_time_per_item": {"data": 0}, "copy_time_per_item": {"data": 3.0},
                   "serialized_copy_time_per_item": {"data": 11.25}, "copy_time": 3.0,
                   "serialized_copy_time": 11.25})
add("copy_stats_empty_dicts", {"total_time": 0.000123, "copy_time_per_item": {}})
add("included_files", ["/etc/postgresql/postgresql.conf", "/etc/postgresql/pg_hba.conf"])
add("backup_label_str",
    "START WAL LOCATION: 0/2000028 (file 000000010000000000000002)\n"
    "CHECKPOINT LOCATION: 0/2000060\nLABEL: it's \"quoted\"\tтест 한글 \U0001F600\n")
add("backup_label_bytes_like", "line1\r\nline2\n")

# --- strings
for name, s in [
    ("s_empty", ""), ("s_plain", "abc"), ("s_squote", "it's"), ("s_dquote", 'say "hi"'),
    ("s_both_quotes", "it's \"x\""), ("s_backslash", "a\\b"), ("s_nl_tab_cr", "a\nb\tc\rd"),
    ("s_nul", "a\x00b"), ("s_del", "a\x7fb"), ("s_c0", "".join(chr(i) for i in range(32))),
    ("s_c1", "".join(chr(i) for i in range(0x80, 0xa0))), ("s_nbsp", "a b"),
    ("s_korean", "한글 테스트"), ("s_emoji", "😀👍🏽"), ("s_ideographic_space", "a　b"),
    ("s_ls_ps", "a b c"), ("s_zwj_bom", "a‍b﻿c"), ("s_soft_hyphen", "a­b"),
    ("s_latin", "café ñ ß"), ("s_private_use", ""), ("s_unassigned", "͸"),
    ("s_nonchar", "\U0010ffff"), ("s_astral_unassigned", "\U000e0080"),
    ("s_tag_char", "\U000e0001"), ("s_only_squote", "'"), ("s_only_dquote", '"'),
    ("s_quote_backslash", "'\\"), ("s_space_variants", "    "),
    ("s_combining", "é"), ("s_surrogate_lookalike", "퟿"),
]:
    add(name, s)

# --- ints
for i in [0, 1, -1, 42, -42, 16390, 2**31, -2**31, 2**63 - 1, -2**63]:
    add("int_%d" % i, i)

# --- floats
for name, f in [
    ("f_zero", 0.0), ("f_negzero", -0.0), ("f_one", 1.0), ("f_12", 12.0), ("f_12_5", 12.5),
    ("f_01", 0.1), ("f_third", 1 / 3), ("f_neg", -3.25), ("f_1e15", 1e15), ("f_1e16", 1e16),
    ("f_1e16p1", 1.2345678e16), ("f_9999", 9999999999999998.0), ("f_1e22", 1e22),
    ("f_1e100", 1e100), ("f_1e-4", 1e-4), ("f_1e-5", 1e-5), ("f_15e-7", 1.5e-7),
    ("f_0001234", 0.0001234), ("f_5e-324", 5e-324), ("f_max", 1.7976931348623157e308),
    ("f_min_normal", 2.2250738585072014e-308), ("f_2_30", 2.0**30), ("f_sum", 0.1 + 0.2),
    ("f_123456789", 123456789.123456789), ("f_neg_exp", -1e-10), ("f_total_seconds", 3723.456789),
]:
    add(name, f)
for name, f in [("f_inf", math.inf), ("f_neginf", -math.inf), ("f_nan", math.nan)]:
    add(name, f, parse=False)

# --- nesting / containers
add("nested", {"a": [1, (2, 3), {"b": None}], "c": (), "d": [()], "e": ((1,),)})
add("dict_int_keys", {1: "a", 2: "b"})
add("dict_tuple_key", {(1, 2): [True, False]})
add("dict_order", {"z": 1, "a": 2, "m": 3})
add("list_of_mixed", [None, True, 0, 1.0, "s", [], (), {}])

# --- parse-only variants (src differs from repr)
for name, src in [
    ("ws_list", "[ 1 ,\n 2 ,\t3 ]"), ("trailing_comma_list", "[1, 2,]"),
    ("trailing_comma_tuple", "(1, 2,)"), ("trailing_comma_dict", "{'a': 1,}"),
    ("one_tuple_ws", "( 1 , )"), ("paren_int", "(1)"), ("paren_nested", "((1,),)"),
    ("neg_int", "-5"), ("neg_float", "-1.5"), ("pos_int", "+5"), ("neg_spaced", "- 5"),
    ("neg_in_list", "[-1, -2.5, - 3]"),
    ("dq_str", '"abc"'), ("dq_with_squote", '"it\'s"'), ("sq_with_escaped_squote", "'it\\'s'"),
    ("dq_with_escaped_dquote", '"say \\"hi\\""'),
    ("esc_basic", "'\\\\ \\n \\r \\t \\a \\b \\f \\v \\' \\\"'"),
    ("esc_x", "'\\x41\\xe9'"), ("esc_u", "'\\u00e9\\u d55c'".replace(" ", "")),
    ("esc_U", "'\\U0001F600'"), ("esc_octal", "'\\101\\0\\377'"), ("esc_unknown", "'\\q'"),
    ("esc_line_continuation", "'a\\\nb'"), ("adjacent_concat", "'a' \"b\" 'c'"),
    ("adjacent_concat_nl", "('a'\n 'b')"),
    ("float_forms", "[1e5, 1E5, .5, 5., 1_0.5, 1e-3, 1e999]"), ("int_forms", "[0x1F, 0o17, 0b11, 1_000, 0]"),
    ("bool_none", "[True, False, None]"), ("leading_trailing_ws", " \t[1] \n"),
    ("nested_ws", "{ 'a' : ( 1 , [ 2 ] ) , 'b' : { } }"),
    ("hash_comment", "[1, # c\n 2]"),
    ("str_with_hash", "'a # b'"), ("tuple_no_paren_not_allowed_in_list", "[(1, 2), (3,)]"),
    ("empty_str_dq", '""'), ("sci_big", "1e16"), ("float_int_like", "10.0"),
    ("tablespaces_dq", '[("ts 1", 16390, "/var/lib/pg tbs")]'),
]:
    add_src(name, src)

reject = [
    "", "   ", "foo", "[1,", "[1 2]", "(1,2", "{'a'}", "{1, 2}", "{'a': }", "{'a' 1}",
    "1 2", "[1] [2]", "'abc", "\"abc", "'a\nb'", "b'x'", "u'x'x", "1+2", "1+2j", "2j", "...",
    "inf", "-inf", "nan", "None1", "none", "true", "[,]", "(,)", ",", "[1,,2]",
    "datetime.datetime(2020, 1, 1)", "datetime.timedelta(seconds=1)", "f(1)", "[x for x in y]",
    "1 if 2 else 3", "lambda: 1", "-'a'", "-None", "-True", "--5", "-[1]", "+'a'", "~1", "not 1",
    "9223372036854775808", "-9223372036854775809", "99999999999999999999",
    "'\\x4'", "'\\u12'", "'\\U00110000'", "'\\N{BULLET}'", "0x", "1__0", "1_", "01", "1.2.3", "1e",
    "{'a': 1, 'b'}", "[1, 2", "[1, 2]]", ")", "(", "'a' 1", "[1]x", "a.b", "x[0]",
    "{**a}", "[*a]", "{1: 2, **a}", "'a' + 'b'", "\"\"\"x\"\"\"y", "r'x'", "f'x'",
]
# Everything in `reject` must either fail literal_eval or be outside the supported type set.
outside = {"b'x'", "1+2j", "2j", "...", "{'a'}", "{1, 2}", "'\\N{BULLET}'", "\"\"\"x\"\"\"y",
           "9223372036854775808", "-9223372036854775809", "99999999999999999999",
           "datetime.datetime(2020, 1, 1)", "datetime.timedelta(seconds=1)", "-'a'", "-None",
           "-True", "--5", "-[1]", "+'a'", "r'x'", "f'x'", "u'x'x"}
for s in reject:
    try:
        ast.literal_eval(s)
        ok = True
    except Exception:
        ok = False
    # accepted by Python => must be an intentionally unsupported type
    if ok:
        assert s in outside or s.startswith("-") or s.startswith("+"), "python accepts %r" % s
        r = ast.literal_eval(s)
        assert isinstance(r, (bytes, complex, set, type(Ellipsis), int, str)), s

out = os.path.join(os.path.dirname(__file__), "../../../crates/core/tests/fixtures/pyrepr/cases.json")
out = os.path.normpath(out)
with open(out, "w", encoding="utf-8") as f:
    json.dump({"python": sys.version.split()[0], "cases": cases, "reject": reject}, f,
              ensure_ascii=True, indent=1)
    f.write("\n")
print("wrote", out, len(cases), "cases", len(reject), "reject")
