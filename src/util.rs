//! Small helpers that mirror the Python standard library behaviour labgrid
//! relies on (`fnmatch.fnmatchcase`, `urllib.parse.urlsplit`,
//! `getpass.getuser`, `socket.gethostname`).

use std::ffi::CStr;

/// Print one line to stdout. When stdout is a closed pipe (`labrust places |
/// head`), die from SIGPIPE quietly like an ordinary Unix tool instead of
/// panicking as `println!` would.
pub fn print_line(line: &str) {
    use std::io::Write;
    let mut out = std::io::stdout().lock();
    if let Err(e) = writeln!(out, "{line}").and_then(|()| out.flush()) {
        if e.kind() == std::io::ErrorKind::BrokenPipe {
            // SAFETY: restoring the default disposition and raising the
            // signal only affects this process, which is meant to end here.
            unsafe {
                libc::signal(libc::SIGPIPE, libc::SIG_DFL);
                libc::raise(libc::SIGPIPE);
            }
        }
        std::process::exit(1);
    }
}

/// Shell-style pattern matching with the semantics of Python's
/// `fnmatch.fnmatchcase`: `*` matches everything (including `/`), `?` matches
/// one character, `[seq]` / `[!seq]` match (not) one character of `seq`.
/// A `[` without closing `]` matches a literal `[`. Case-sensitive.
pub fn fnmatchcase(name: &str, pattern: &str) -> bool {
    let name: Vec<char> = name.chars().collect();
    let pat: Vec<char> = pattern.chars().collect();
    match_from(&name, &pat)
}

fn match_from(name: &[char], pat: &[char]) -> bool {
    let (mut n, mut p) = (0usize, 0usize);
    // Backtracking position for the most recent '*': (pattern index after
    // the star, name index the star currently extends to).
    let mut star: Option<(usize, usize)> = None;

    while n < name.len() {
        if p < pat.len() {
            match pat[p] {
                '*' => {
                    // collapse consecutive stars
                    while p < pat.len() && pat[p] == '*' {
                        p += 1;
                    }
                    star = Some((p, n));
                    continue;
                }
                '?' => {
                    n += 1;
                    p += 1;
                    continue;
                }
                '[' => {
                    if let Some((matched, len)) = match_class(name[n], &pat[p..]) {
                        if matched {
                            n += 1;
                            p += len;
                            continue;
                        }
                    } else if name[n] == '[' {
                        // unterminated class: literal '['
                        n += 1;
                        p += 1;
                        continue;
                    }
                }
                c => {
                    if c == name[n] {
                        n += 1;
                        p += 1;
                        continue;
                    }
                }
            }
        }
        // mismatch: backtrack to the last star, letting it eat one more char
        match star {
            Some((sp, sn)) => {
                p = sp;
                n = sn + 1;
                star = Some((sp, sn + 1));
            }
            None => return false,
        }
    }
    // name exhausted: the remaining pattern may only consist of stars
    pat[p..].iter().all(|&c| c == '*')
}

/// Try to match `c` against the character class at the start of `pat`
/// (which begins with `[`). Returns `None` if the class is not terminated,
/// otherwise `(matched, length of the class in the pattern)`.
fn match_class(c: char, pat: &[char]) -> Option<(bool, usize)> {
    debug_assert_eq!(pat[0], '[');
    let mut i = 1;
    let negate = i < pat.len() && pat[i] == '!';
    if negate {
        i += 1;
    }
    // a ']' directly after '[' or '[!' is a literal member of the class
    let start = i;
    if i < pat.len() && pat[i] == ']' {
        i += 1;
    }
    while i < pat.len() && pat[i] != ']' {
        i += 1;
    }
    if i >= pat.len() {
        return None;
    }
    let body = &pat[start..i];
    let len = i + 1;

    let mut matched = false;
    let mut j = 0;
    while j < body.len() {
        if j + 2 < body.len() && body[j + 1] == '-' {
            let (lo, hi) = (body[j], body[j + 2]);
            // Python drops ranges whose bounds are reversed (e.g. [z-a])
            if lo <= hi && lo <= c && c <= hi {
                matched = true;
            }
            j += 3;
        } else {
            if body[j] == c {
                matched = true;
            }
            j += 1;
        }
    }
    Some((matched != negate, len))
}

/// Split `host[:port]` the way labgrid does with
/// `urlparse("//" + host)` (or the value itself if it already contains
/// `//`): returns the lowercased hostname and the optional port.
pub fn split_host_port(value: &str) -> Result<(String, Option<u16>), String> {
    let netloc = match value.find("//") {
        Some(i) => &value[i + 2..],
        None => value,
    };
    let netloc = netloc.split(['/', '?', '#']).next().unwrap_or("");
    let hostport = match netloc.rfind('@') {
        Some(i) => &netloc[i + 1..],
        None => netloc,
    };

    let (host, port) = if let Some(rest) = hostport.strip_prefix('[') {
        let end = rest
            .find(']')
            .ok_or_else(|| format!("invalid IPv6 address in '{value}'"))?;
        let host = &rest[..end];
        let after = &rest[end + 1..];
        let port = match after.strip_prefix(':') {
            Some(p) => Some(p),
            None if after.is_empty() => None,
            None => return Err(format!("invalid host specification '{value}'")),
        };
        (host, port)
    } else {
        match hostport.rfind(':') {
            Some(i) => (&hostport[..i], Some(&hostport[i + 1..])),
            None => (hostport, None),
        }
    };

    let port = match port {
        None | Some("") => None,
        Some(p) => Some(
            p.parse::<u16>()
                .map_err(|_| format!("invalid port '{p}' in '{value}'"))?,
        ),
    };
    if host.is_empty() {
        return Err(format!("no host given in '{value}'"));
    }
    Ok((host.to_lowercase(), port))
}

/// Format `host:port`, bracketing IPv6 addresses.
pub fn join_host_port(host: &str, port: u16) -> String {
    if host.contains(':') {
        format!("[{host}]:{port}")
    } else {
        format!("{host}:{port}")
    }
}

fn env_nonempty(key: &str) -> Option<String> {
    std::env::var(key).ok().filter(|v| !v.is_empty())
}

/// `LG_USERNAME`, otherwise Python's `getpass.getuser()`.
pub fn get_user() -> Result<String, String> {
    if let Ok(u) = std::env::var("LG_USERNAME") {
        // Python: os.environ.get("LG_USERNAME", getuser()) -> empty string is kept
        return Ok(u);
    }
    for key in ["LOGNAME", "USER", "LNAME", "USERNAME"] {
        if let Some(u) = env_nonempty(key) {
            return Ok(u);
        }
    }
    // SAFETY: getpwuid returns a pointer to static storage or NULL; we copy
    // the name out immediately and never call it concurrently.
    unsafe {
        let pw = libc::getpwuid(libc::getuid());
        if pw.is_null() || (*pw).pw_name.is_null() {
            return Err("could not determine user name, set LG_USERNAME".into());
        }
        Ok(CStr::from_ptr((*pw).pw_name).to_string_lossy().into_owned())
    }
}

/// `labgrid.util.helper.get_user()`, which names the per-user file cache on
/// exporters: `USER`, otherwise the password database (not `LG_USERNAME`).
pub fn get_cache_user() -> Result<String, String> {
    if let Some(u) = env_nonempty("USER") {
        return Ok(u);
    }
    // SAFETY: as in get_user
    unsafe {
        let pw = libc::getpwuid(libc::getuid());
        if pw.is_null() || (*pw).pw_name.is_null() {
            return Err("could not determine user name, set USER".into());
        }
        Ok(CStr::from_ptr((*pw).pw_name).to_string_lossy().into_owned())
    }
}

/// Python's `shlex.quote`: quote a word for a POSIX shell.
pub fn shell_quote(s: &str) -> String {
    let safe = |c: char| c.is_ascii_alphanumeric() || "@%+=:,./_-".contains(c);
    if !s.is_empty() && s.chars().all(safe) {
        return s.to_string();
    }
    format!("'{}'", s.replace('\'', "'\"'\"'"))
}

/// Python's `os.path.join(a, b)` for a relative `b`.
pub fn path_join(a: &str, b: &str) -> String {
    if a.is_empty() || a.ends_with('/') {
        format!("{a}{b}")
    } else {
        format!("{a}/{b}")
    }
}

/// `os.path.dirname`.
pub fn path_dirname(p: &str) -> &str {
    match p.rfind('/') {
        None => "",
        Some(i) => {
            let head = &p[..=i];
            let trimmed = head.trim_end_matches('/');
            if trimmed.is_empty() { head } else { trimmed }
        }
    }
}

/// `LG_HOSTNAME`, otherwise `gethostname()`.
pub fn get_hostname() -> Result<String, String> {
    if let Ok(h) = std::env::var("LG_HOSTNAME") {
        return Ok(h);
    }
    let mut buf = [0u8; 256];
    // SAFETY: buf is valid for buf.len() bytes.
    let rc = unsafe { libc::gethostname(buf.as_mut_ptr().cast(), buf.len()) };
    if rc != 0 {
        return Err("gethostname() failed, set LG_HOSTNAME".into());
    }
    let end = buf.iter().position(|&b| b == 0).unwrap_or(buf.len());
    Ok(String::from_utf8_lossy(&buf[..end]).into_owned())
}

/// Reservation id from `LG_RESERVATION` (or the deprecated `LG_TOKEN`).
pub fn reservation_id_from_env() -> Option<String> {
    let rid = env_nonempty("LG_RESERVATION");
    let legacy = env_nonempty("LG_TOKEN");
    if let Some(rid) = rid {
        if legacy.as_ref().is_some_and(|l| *l != rid) {
            eprintln!(
                "warning: LG_RESERVATION and deprecated LG_TOKEN are set to different values; using LG_RESERVATION"
            );
        }
        return Some(rid);
    }
    if legacy.is_some() {
        eprintln!("warning: LG_TOKEN is deprecated; use LG_RESERVATION instead");
    }
    legacy
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fnmatch_basics() {
        assert!(fnmatchcase("exporter1", "*"));
        assert!(fnmatchcase("", "*"));
        assert!(!fnmatchcase("", "?"));
        assert!(fnmatchcase("a/b/c", "a*c"));
        assert!(fnmatchcase("rpi-3", "rpi-?"));
        assert!(!fnmatchcase("rpi-30", "rpi-?"));
        assert!(fnmatchcase("NetworkSerialPort", "Network*Port"));
        assert!(!fnmatchcase("networkserialport", "NetworkSerialPort"));
        assert!(fnmatchcase("b", "[abc]"));
        assert!(!fnmatchcase("d", "[abc]"));
        assert!(fnmatchcase("d", "[!abc]"));
        assert!(fnmatchcase("5", "[0-9]"));
        assert!(fnmatchcase("]", "[]]"));
        assert!(fnmatchcase("x]", "x[]]"));
        assert!(fnmatchcase("[", "["));
        assert!(fnmatchcase("[ab", "[ab"));
        assert!(fnmatchcase("aXbXc", "a*b*c"));
        assert!(!fnmatchcase("aXbXd", "a*b*c"));
        assert!(fnmatchcase("abcabc", "*abc"));
        assert!(fnmatchcase("a-", "a[-]"));
        assert!(fnmatchcase("-", "[a-]"));
    }

    #[test]
    fn host_port() {
        assert_eq!(split_host_port("Exporter").unwrap(), ("exporter".into(), None));
        assert_eq!(split_host_port("pdu:1234").unwrap(), ("pdu".into(), Some(1234)));
        assert_eq!(split_host_port("[::1]:20408").unwrap(), ("::1".into(), Some(20408)));
        assert_eq!(split_host_port("[fe80::1]").unwrap(), ("fe80::1".into(), None));
        assert_eq!(
            split_host_port("http://user:pw@host:81/path").unwrap(),
            ("host".into(), Some(81))
        );
        assert!(split_host_port("host:abc").is_err());
        assert!(split_host_port("").is_err());
        assert_eq!(join_host_port("::1", 1), "[::1]:1");
        assert_eq!(join_host_port("h", 1), "h:1");
    }

    #[test]
    fn shell_quoting() {
        assert_eq!(shell_quote("/srv/tftp/fw-1.2_x.bin"), "/srv/tftp/fw-1.2_x.bin");
        assert_eq!(shell_quote(""), "''");
        assert_eq!(shell_quote("a b"), "'a b'");
        assert_eq!(shell_quote("it's"), "'it'\"'\"'s'");
        assert_eq!(shell_quote("$(x)"), "'$(x)'");
    }

    #[test]
    fn paths_like_python() {
        assert_eq!(path_join("/srv/tftp", "f"), "/srv/tftp/f");
        assert_eq!(path_join("/srv/tftp/", "f"), "/srv/tftp/f");
        assert_eq!(path_join("", "f"), "f");
        assert_eq!(path_dirname("/srv/tftp/f"), "/srv/tftp");
        assert_eq!(path_dirname("/f"), "/");
        assert_eq!(path_dirname("f"), "");
        assert_eq!(path_dirname("/a//f"), "/a");
    }
}
