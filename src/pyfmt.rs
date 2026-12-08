//! Python value formatting used by labgrid-client's output: `repr()` of
//! the values a resource can carry, `pprint.pformat()` (Python 3.13, default
//! width 80, sorted dicts) and `str(datetime.fromtimestamp(t))`.

use unicode_general_category::{GeneralCategory, get_general_category};

/// The Python objects labgrid builds from coordinator data.
#[derive(Clone, Debug, PartialEq)]
pub enum PyObj {
    None,
    Bool(bool),
    Int(i128),
    Float(f64),
    Str(String),
    /// Keys are kept sorted, as pprint prints them (`sort_dicts=True`).
    Dict(Vec<(String, PyObj)>),
}

impl PyObj {
    pub fn dict(mut items: Vec<(String, PyObj)>) -> PyObj {
        items.sort_by(|a, b| a.0.cmp(&b.0));
        PyObj::Dict(items)
    }
}

/// `str.isprintable()` for one character: everything except the categories
/// Cc, Cf, Cs, Co, Cn, Zl, Zp and Zs (but the ASCII space is printable).
fn is_printable(c: char) -> bool {
    if c == ' ' {
        return true;
    }
    use GeneralCategory::*;
    !matches!(
        get_general_category(c),
        Control
            | Format
            | Surrogate
            | PrivateUse
            | Unassigned
            | LineSeparator
            | ParagraphSeparator
            | SpaceSeparator
    )
}

/// `str.isspace()` for one character (the `\s` of Python's `re`).
fn is_space(c: char) -> bool {
    c.is_whitespace() || ('\x1c'..='\x1f').contains(&c)
}

/// `repr(str)`.
pub fn repr_str(s: &str) -> String {
    let quote = if s.contains('\'') && !s.contains('"') { '"' } else { '\'' };
    let mut out = String::with_capacity(s.len() + 2);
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
            c if (c as u32) < 0x20 || c as u32 == 0x7f => out.push_str(&format!("\\x{:02x}", c as u32)),
            c if (c as u32) < 0x7f => out.push(c),
            c if is_printable(c) => out.push(c),
            c if (c as u32) <= 0xff => out.push_str(&format!("\\x{:02x}", c as u32)),
            c if (c as u32) <= 0xffff => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push_str(&format!("\\U{:08x}", c as u32)),
        }
    }
    out.push(quote);
    out
}

/// `repr(float)`: the shortest round-tripping digits, in positional
/// notation for 1e-4 <= |x| < 1e16 and scientific notation otherwise.
pub fn repr_float(f: f64) -> String {
    if f.is_nan() {
        return "nan".into();
    }
    if f.is_infinite() {
        return if f > 0.0 { "inf" } else { "-inf" }.into();
    }
    if f == 0.0 {
        return if f.is_sign_negative() { "-0.0" } else { "0.0" }.into();
    }
    // Rust's `{:e}` gives the shortest round-trip digits ("-1.2345e-7").
    // When two such digit strings are equally close to the value, Python
    // takes the even one and Rust may not: prefer the correctly rounded
    // (ties to even) string of the same length whenever it round-trips too.
    let mut sci = format!("{f:e}");
    let ndigits = sci.split('e').next().unwrap().chars().filter(char::is_ascii_digit).count();
    let rounded = format!("{:.*e}", ndigits - 1, f);
    if rounded.parse::<f64>() == Ok(f) {
        sci = rounded;
    }
    let (mantissa, exp) = sci.split_once('e').unwrap();
    let exp: i32 = exp.parse().unwrap();
    let (sign, mantissa) = match mantissa.strip_prefix('-') {
        Some(m) => ("-", m),
        None => ("", mantissa),
    };
    let digits: String = mantissa.chars().filter(|c| *c != '.').collect();
    // Python's decpt: value = 0.DIGITS * 10**decpt
    let decpt = exp + 1;
    if decpt <= -4 || decpt > 16 {
        let mut m = digits[..1].to_string();
        if digits.len() > 1 {
            m.push('.');
            m.push_str(&digits[1..]);
        }
        let esign = if exp < 0 { '-' } else { '+' };
        return format!("{sign}{m}e{esign}{:02}", exp.abs());
    }
    let n = digits.len() as i32;
    let body = if decpt <= 0 {
        format!("0.{}{digits}", "0".repeat((-decpt) as usize))
    } else if decpt >= n {
        format!("{digits}{}.0", "0".repeat((decpt - n) as usize))
    } else {
        format!("{}.{}", &digits[..decpt as usize], &digits[decpt as usize..])
    };
    format!("{sign}{body}")
}

/// `repr(obj)` (pprint's `_safe_repr` gives the same for these types).
pub fn repr(obj: &PyObj) -> String {
    match obj {
        PyObj::None => "None".into(),
        PyObj::Bool(true) => "True".into(),
        PyObj::Bool(false) => "False".into(),
        PyObj::Int(i) => i.to_string(),
        PyObj::Float(f) => repr_float(*f),
        PyObj::Str(s) => repr_str(s),
        PyObj::Dict(items) => {
            let parts: Vec<String> = items.iter().map(|(k, v)| format!("{}: {}", repr_str(k), repr(v))).collect();
            format!("{{{}}}", parts.join(", "))
        }
    }
}

const WIDTH: usize = 80;

fn char_len(s: &str) -> usize {
    s.chars().count()
}

/// `pprint.pformat(obj)`.
pub fn pformat(obj: &PyObj) -> String {
    let mut out = String::new();
    format_obj(obj, &mut out, 0, 0, 0);
    out
}

// PrettyPrinter._format
fn format_obj(obj: &PyObj, out: &mut String, indent: usize, allowance: usize, level: usize) {
    let rep = repr(obj);
    let max_width = WIDTH as isize - indent as isize - allowance as isize;
    if char_len(&rep) as isize > max_width {
        match obj {
            PyObj::Dict(items) => return pprint_dict(items, out, indent, allowance, level + 1),
            PyObj::Str(s) => return pprint_str(s, out, indent, allowance, level + 1),
            _ => {}
        }
    }
    out.push_str(&rep);
}

// PrettyPrinter._pprint_dict and _format_dict_items
fn pprint_dict(items: &[(String, PyObj)], out: &mut String, indent: usize, allowance: usize, level: usize) {
    out.push('{');
    if !items.is_empty() {
        let allowance = allowance + 1;
        let indent = indent + 1;
        let delimnl = format!(",\n{}", " ".repeat(indent));
        let last_index = items.len() - 1;
        for (i, (key, ent)) in items.iter().enumerate() {
            let last = i == last_index;
            let rep = repr_str(key);
            out.push_str(&rep);
            out.push_str(": ");
            format_obj(ent, out, indent + char_len(&rep) + 2, if last { allowance } else { 1 }, level);
            if !last {
                out.push_str(&delimnl);
            }
        }
    }
    out.push('}');
}

/// `str.splitlines(keepends=True)`.
fn splitlines_keepends(s: &str) -> Vec<&str> {
    let mut lines = Vec::new();
    let mut start = 0;
    let mut it = s.char_indices().peekable();
    while let Some((i, c)) = it.next() {
        let end = match c {
            '\r' => match it.peek() {
                Some((j, '\n')) => {
                    let j = *j;
                    it.next();
                    j + 1
                }
                _ => i + 1,
            },
            '\n' | '\x0b' | '\x0c' | '\x1c' | '\x1d' | '\x1e' | '\u{85}' | '\u{2028}' | '\u{2029}' => {
                i + c.len_utf8()
            }
            _ => continue,
        };
        lines.push(&s[start..end]);
        start = end;
    }
    if start < s.len() {
        lines.push(&s[start..]);
    }
    lines
}

/// `re.findall(r'\S*\s*', line)` without the final empty match.
fn word_parts(line: &str) -> Vec<&str> {
    let mut parts = Vec::new();
    let mut start = 0;
    let chars: Vec<(usize, char)> = line.char_indices().collect();
    let mut k = 0;
    while k < chars.len() {
        while k < chars.len() && !is_space(chars[k].1) {
            k += 1;
        }
        while k < chars.len() && is_space(chars[k].1) {
            k += 1;
        }
        let end = if k < chars.len() { chars[k].0 } else { line.len() };
        parts.push(&line[start..end]);
        start = end;
    }
    parts
}

// PrettyPrinter._pprint_str
fn pprint_str(s: &str, out: &mut String, indent: usize, allowance: usize, level: usize) {
    if s.is_empty() {
        out.push_str(&repr_str(s));
        return;
    }
    let (indent, allowance) = if level == 1 { (indent + 1, allowance + 1) } else { (indent, allowance) };
    let max_width = WIDTH as isize - indent as isize;
    let mut max_width1 = max_width;
    let lines = splitlines_keepends(s);
    let mut chunks: Vec<String> = Vec::new();
    for (i, line) in lines.iter().enumerate() {
        let rep = repr_str(line);
        let last_line = i == lines.len() - 1;
        if last_line {
            max_width1 -= allowance as isize;
        }
        if char_len(&rep) as isize <= max_width1 {
            chunks.push(rep);
        } else {
            let parts = word_parts(line);
            let mut max_width2 = max_width;
            let mut current = String::new();
            for (j, part) in parts.iter().enumerate() {
                let candidate = format!("{current}{part}");
                if j == parts.len() - 1 && last_line {
                    max_width2 -= allowance as isize;
                }
                if char_len(&repr_str(&candidate)) as isize > max_width2 {
                    if !current.is_empty() {
                        chunks.push(repr_str(&current));
                    }
                    current = part.to_string();
                } else {
                    current = candidate;
                }
            }
            if !current.is_empty() {
                chunks.push(repr_str(&current));
            }
        }
    }
    if chunks.len() == 1 {
        // Python writes the repr of the (only) line here
        out.push_str(&repr_str(lines[lines.len() - 1]));
        return;
    }
    if level == 1 {
        out.push('(');
    }
    for (i, rep) in chunks.iter().enumerate() {
        if i > 0 {
            out.push('\n');
            out.push_str(&" ".repeat(indent));
        }
        out.push_str(rep);
    }
    if level == 1 {
        out.push(')');
    }
}

/// `textwrap.indent(text, prefix)`: prefix every line that is not only
/// whitespace.
pub fn indent(text: &str, prefix: &str) -> String {
    let mut out = String::new();
    for line in splitlines_keepends(text) {
        if !line.trim_matches(is_space).is_empty() {
            out.push_str(prefix);
        }
        out.push_str(line);
    }
    out
}

/// Local broken-down time of a Unix timestamp.
fn localtime(secs: i64) -> libc::tm {
    // SAFETY: localtime_r only writes the provided struct.
    unsafe {
        let t: libc::time_t = secs as libc::time_t;
        let mut tm: libc::tm = std::mem::zeroed();
        libc::localtime_r(&t, &mut tm);
        tm
    }
}

/// Split a float timestamp like `datetime.fromtimestamp`: whole seconds and
/// microseconds, rounded half to even.
fn split_timestamp(t: f64) -> (i64, u32) {
    let secs = t.trunc();
    let frac = t - secs;
    let mut us = (frac * 1e6).round_ties_even() as i64;
    let mut secs = secs as i64;
    if us >= 1_000_000 {
        secs += 1;
        us -= 1_000_000;
    } else if us < 0 {
        secs -= 1;
        us += 1_000_000;
    }
    (secs, us as u32)
}

/// `str(datetime.fromtimestamp(t))` in the local time zone.
pub fn datetime_str(t: f64) -> String {
    let (secs, us) = split_timestamp(t);
    let tm = localtime(secs);
    let mut s = format!(
        "{:04}-{:02}-{:02} {:02}:{:02}:{:02}",
        tm.tm_year + 1900,
        tm.tm_mon + 1,
        tm.tm_mday,
        tm.tm_hour,
        tm.tm_min,
        tm.tm_sec
    );
    if us != 0 {
        s.push_str(&format!(".{us:06}"));
    }
    s
}

/// `f"{datetime.fromtimestamp(t):%Y-%m-%d}"`.
pub fn date_str(t: f64) -> String {
    let tm = localtime(split_timestamp(t).0);
    format!("{:04}-{:02}-{:02}", tm.tm_year + 1900, tm.tm_mon + 1, tm.tm_mday)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Compare against the real Python on random values. Needs python3:
    /// `cargo test -- --ignored matches_python`
    #[test]
    #[ignore]
    fn matches_python() {
        let mut seed: u64 = 0x9e3779b97f4a7c15;
        let mut rnd = move |n: u64| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed % n
        };
        const ALPHABET: &[char] = &[
            'a', 'b', 'Z', '0', ' ', ' ', ' ', '\'', '"', '\\', '\n', '\r', '\t', '\x0b', '\x1c', '\x7f',
            '\u{85}', '\u{a0}', '\u{ad}', 'é', '\u{2028}', '\u{3000}', '\u{200b}', '\u{e000}', '日', '🙂',
            '\u{1f}', '/', '-', '.',
        ];
        fn generate(rnd: &mut dyn FnMut(u64) -> u64, depth: u32) -> PyObj {
            match rnd(if depth > 2 { 6 } else { 8 }) {
                0 => PyObj::None,
                1 => PyObj::Bool(rnd(2) == 1),
                2 => {
                    let v = rnd(u64::MAX) as i128 - (rnd(2) as i128) * (1 << 64);
                    let shift = rnd(64);
                    PyObj::Int(v >> shift)
                }
                3 => PyObj::Float(f64::from_bits(rnd(u64::MAX))),
                4 => PyObj::Float((rnd(2_000_000) as f64 - 1e6) * 10f64.powi(rnd(40) as i32 - 20)),
                5 | 6 => {
                    let max = if rnd(3) == 0 { 200 } else { 30 };
                    let len = rnd(max);
                    PyObj::Str((0..len).map(|_| ALPHABET[rnd(ALPHABET.len() as u64) as usize]).collect())
                }
                _ => {
                    let n = rnd(6);
                    let items = (0..n)
                        .map(|i| (format!("k{}{}", rnd(3), i), generate(rnd, depth + 1)))
                        .collect();
                    PyObj::dict(items)
                }
            }
        }
        fn py(o: &PyObj) -> String {
            let s = |s: &str| format!("S({:?})", s.chars().map(|c| c as u32).collect::<Vec<_>>());
            match o {
                PyObj::None => "None".into(),
                PyObj::Bool(b) => format!("bool({})", *b as u8),
                PyObj::Int(i) => i.to_string(),
                PyObj::Float(f) => format!("F('{:016x}')", f.to_bits()),
                PyObj::Str(x) => s(x),
                PyObj::Dict(items) => {
                    let parts: Vec<String> = items.iter().map(|(k, v)| format!("({}, {})", s(k), py(v))).collect();
                    format!("dict([{}])", parts.join(", "))
                }
            }
        }
        let mut cases = Vec::new();
        for _ in 0..3000 {
            let obj = generate(&mut rnd, 0);
            let t = (rnd(4_000_000_000) as f64) + (rnd(1_000_000) as f64) / 1e6 * (rnd(2) as f64);
            cases.push((obj, t));
        }
        let mut script = String::from(
            "import pprint, struct, textwrap, datetime\n\
             S = lambda c: ''.join(map(chr, c))\n\
             F = lambda h: struct.unpack('>d', bytes.fromhex(h))[0]\n\
             out = []\n",
        );
        for (obj, t) in &cases {
            script.push_str(&format!(
                "o = {}\nout.append(textwrap.indent(pprint.pformat(o), '      ') + '\\x00' + str(datetime.datetime.fromtimestamp({t:?})) + '\\x00' + f'{{datetime.datetime.fromtimestamp({t:?}):%Y-%m-%d}}')\n",
                py(obj)
            ));
        }
        script.push_str("import sys\nsys.stdout.write('\\x01'.join(out))\n");
        let mut child = std::process::Command::new("python3")
            .args(["-I", "-"])
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .spawn()
            .unwrap();
        std::io::Write::write_all(&mut child.stdin.take().unwrap(), script.as_bytes()).unwrap();
        let out = child.wait_with_output().unwrap();
        assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
        let text = String::from_utf8(out.stdout).unwrap();
        let expected: Vec<&str> = text.split('\x01').collect();
        assert_eq!(expected.len(), cases.len());
        for ((obj, t), want) in cases.iter().zip(expected) {
            let got = format!("{}\x00{}\x00{}", indent(&pformat(obj), "      "), datetime_str(*t), date_str(*t));
            assert_eq!(got, want, "object {obj:?}, timestamp {t}");
        }
    }

    #[test]
    fn floats() {
        for (f, want) in [
            (1.0, "1.0"),
            (0.1, "0.1"),
            (1e16, "1e+16"),
            (1234567890123456.0, "1234567890123456.0"),
            (0.0001, "0.0001"),
            (0.00001, "1e-05"),
            (-1.5e-7, "-1.5e-07"),
            (1.5e300, "1.5e+300"),
            (123.456, "123.456"),
            (-0.0, "-0.0"),
            (f64::from_bits(0xc31a75bb9d549349), "-1861949513344210.2"),
            (f64::INFINITY, "inf"),
        ] {
            assert_eq!(repr_float(f), want, "{f}");
        }
    }

    #[test]
    fn strings() {
        assert_eq!(repr_str("a'b"), "\"a'b\"");
        assert_eq!(repr_str("a'b\""), "'a\\'b\"'");
        assert_eq!(repr_str("tab\there\x01\x7f\u{a0}é\u{2028}"), "'tab\\there\\x01\\x7f\\xa0é\\u2028'");
    }
}
