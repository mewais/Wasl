//! The text a pairing reads and writes, as pure functions: key lines, the `authorized_keys`
//! line of a pair key and the rewrite of that file, the pinned `known_hosts`, and the OpenSSH
//! version.

use base64::Engine;
use wasl_proto::pair::pair_comment;

/// The options of a pair key's `authorized_keys` line after its forced command. `restrict`
/// (OpenSSH 7.2+) turns off every forwarding and the pty, including any a later OpenSSH adds;
/// the explicit options repeat it for whoever reads the file. An sshd older than 7.2 refuses
/// the whole line for the unknown `restrict`: the accept warns of it and the pin's test dial
/// shows it.
const RESTRICTIONS: &str =
    "restrict,no-pty,no-port-forwarding,no-agent-forwarding,no-X11-forwarding";

/// Key types a pairing takes (OpenSSH's names).
const KEY_TYPES: &[&str] = &[
    "ssh-ed25519",
    "ecdsa-sha2-nistp256",
    "ecdsa-sha2-nistp384",
    "ecdsa-sha2-nistp521",
    "ssh-rsa",
    "sk-ssh-ed25519@openssh.com",
    "sk-ecdsa-sha2-nistp256@openssh.com",
];

/// A public key as `<type> <base64>`, checked: a known type whose base64 decodes to a key
/// blob that names the same type (so a key pasted with a wrong or garbled half is refused).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PublicKey {
    pub kind: String,
    pub b64: String,
}

impl PublicKey {
    /// The first two whitespace-separated words of `line` (a comment after them is ignored).
    pub fn parse(line: &str) -> Result<PublicKey, String> {
        let mut words = line.split_whitespace();
        let (Some(kind), Some(b64)) = (words.next(), words.next()) else {
            return Err(format!(
                "a key is `<type> <base64> [comment]`, got {:?}",
                shorten(line)
            ));
        };
        if !KEY_TYPES.contains(&kind) {
            return Err(format!("unsupported key type {:?}", shorten(kind)));
        }
        let blob = base64::engine::general_purpose::STANDARD
            .decode(b64)
            .map_err(|e| format!("the {kind} key's base64 does not decode: {e}"))?;
        // The blob starts with the type as an ssh string: a 4-byte big-endian length, then
        // the name.
        let named = blob
            .get(..4)
            .map(|n| u32::from_be_bytes([n[0], n[1], n[2], n[3]]) as usize)
            .and_then(|n| blob.get(4..4 + n));
        if named != Some(kind.as_bytes()) {
            return Err(format!("the key's data is not a {kind} key"));
        }
        Ok(PublicKey {
            kind: kind.to_string(),
            b64: b64.to_string(),
        })
    }

    /// `<type> <base64>`.
    pub fn text(&self) -> String {
        format!("{} {}", self.kind, self.b64)
    }
}

fn shorten(s: &str) -> String {
    s.chars().take(40).collect()
}

/// The `authorized_keys` line of host `from`'s pair key: the forced command `forced` with
/// `--from <from>` appended, the restrictions, the key, and the comment `wasl-pair:<from>` that
/// marks the line as the pairing's. Every word of the command must be a plain token (no
/// whitespace, `"` or `\`), since the line has no quoting inside its `command="…"`.
pub(crate) fn authorized_line(
    forced: &[String],
    from: &str,
    key: &PublicKey,
) -> Result<String, String> {
    let from_flag = ["--from".to_string(), from.to_string()];
    let words: Vec<&String> = forced.iter().chain(from_flag.iter()).collect();
    if forced.is_empty() {
        return Err("the forced command is empty".into());
    }
    for w in &words {
        if w.is_empty()
            || w.chars()
                .any(|c| c.is_whitespace() || c.is_control() || c == '"' || c == '\\')
        {
            return Err(format!(
                "{w:?} cannot be part of an authorized_keys forced command (no whitespace, quotes or backslashes)"
            ));
        }
    }
    let command = words
        .iter()
        .map(|w| w.as_str())
        .collect::<Vec<_>>()
        .join(" ");
    Ok(format!(
        "command=\"{command}\",{RESTRICTIONS} {} {}",
        key.text(),
        pair_comment(from)
    ))
}

/// Whether `line` (one line of `authorized_keys`, its line ending included or not) is the
/// pairing line of host `from`: its last word is `wasl-pair:<from>`.
pub(crate) fn is_pair_line(line: &str, from: &str) -> bool {
    line.split_whitespace().next_back() == Some(pair_comment(from).as_str())
}

/// The hosts whose pairing lines `text` holds, in order of appearance, without repeats.
pub(crate) fn paired_hosts(text: &str) -> Vec<String> {
    let mut v: Vec<String> = Vec::new();
    for line in text.lines() {
        let host = line
            .split_whitespace()
            .next_back()
            .and_then(|w| w.strip_prefix("wasl-pair:"));
        if let Some(h) = host.filter(|h| !h.is_empty()) {
            if !v.iter().any(|x| x == h) {
                v.push(h.to_string());
            }
        }
    }
    v
}

/// `existing` (an `authorized_keys` file's text) without every pairing line of `from`, with
/// `new` appended when given; every other line is kept byte for byte. Returns the text and how
/// many lines were removed.
pub(crate) fn rewrite_authorized(existing: &str, from: &str, new: Option<&str>) -> (String, u32) {
    let mut out = String::with_capacity(existing.len() + new.map_or(0, |n| n.len() + 1));
    let mut removed = 0u32;
    for line in existing.split_inclusive('\n') {
        if is_pair_line(line, from) {
            removed += 1;
        } else {
            out.push_str(line);
        }
    }
    if let Some(n) = new {
        if !out.is_empty() && !out.ends_with('\n') {
            out.push('\n');
        }
        out.push_str(n);
        out.push('\n');
    }
    (out, removed)
}

/// The pinned `known_hosts` of the link to `host`: each of `keys` under the alias
/// `wasl-<host>` (the `HostKeyAlias` a link dials with, so the keys hold whatever address a
/// route uses). Refuses an empty list or any key that does not parse.
pub(crate) fn known_hosts(host: &str, keys: &[String]) -> Result<String, String> {
    if keys.is_empty() {
        return Err("no host key was given".into());
    }
    let mut out = String::new();
    for k in keys {
        let key = PublicKey::parse(k)?;
        out.push_str(&format!(
            "{} {}\n",
            crate::links::host_key_alias(host),
            key.text()
        ));
    }
    Ok(out)
}

/// The OpenSSH version `(major, minor)` in what `ssh -V` prints (`OpenSSH_9.6p1 …`,
/// `OpenSSH_for_Windows_8.1p1 …`).
pub(crate) fn parse_openssh_version(text: &str) -> Option<(u32, u32)> {
    let rest = &text[text.find("OpenSSH_")? + "OpenSSH_".len()..];
    let rest = rest.strip_prefix("for_Windows_").unwrap_or(rest);
    let (major, rest) = rest.split_once('.')?;
    let minor: String = rest.chars().take_while(char::is_ascii_digit).collect();
    Some((major.parse().ok()?, minor.parse().ok()?))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A real ed25519 public key (from ssh-keygen).
    const ED: &str =
        "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIOMqqnkVzrm0SdG6UOoqKLsabgH5C7okWi0dh2l9GKJl";

    fn key() -> PublicKey {
        PublicKey::parse(&format!("{ED} someone@somewhere")).unwrap()
    }

    #[test]
    fn keys_are_checked_by_type_and_content() {
        assert_eq!(key().text(), ED);
        assert!(PublicKey::parse("garbage").is_err());
        assert!(PublicKey::parse("ssh-dss AAAAB3NzaC1kc3M=").is_err());
        assert!(PublicKey::parse("ssh-ed25519 !!!").is_err());
        // Valid base64 of an rsa blob under the ed25519 name.
        assert!(PublicKey::parse("ssh-ed25519 AAAAB3NzaC1yc2EAAAADAQAB").is_err());
    }

    #[test]
    fn the_line_forces_the_bridge_and_restricts_everything() {
        let forced: Vec<String> = ["/opt/wasl", "bridge", "--peer", "--forced"]
            .map(String::from)
            .to_vec();
        let line = authorized_line(&forced, "a", &key()).unwrap();
        assert_eq!(
            line,
            format!(
                "command=\"/opt/wasl bridge --peer --forced --from a\",restrict,no-pty,no-port-forwarding,no-agent-forwarding,no-X11-forwarding {ED} wasl-pair:a"
            )
        );
        assert!(is_pair_line(&line, "a"));
        for bad in ["/my dir/wasl", "/x\"y", "/x\\y", "/x\ny"] {
            let f = vec![bad.to_string(), "bridge".into()];
            assert!(authorized_line(&f, "a", &key()).is_err(), "{bad:?}");
        }
        assert!(authorized_line(&forced, "a b", &key()).is_err());
        assert!(authorized_line(&[], "a", &key()).is_err());
    }

    #[test]
    fn a_rewrite_touches_only_the_hosts_lines() {
        let existing = "ssh-rsa AAA user@x\r\n# a comment wasl-pair:a is not last\nk1 wasl-pair:a\nssh-ed25519 BBB wasl-pair:ab\nk2 wasl-pair:a";
        let (out, removed) = rewrite_authorized(existing, "a", None);
        assert_eq!(removed, 2);
        assert_eq!(
            out,
            "ssh-rsa AAA user@x\r\n# a comment wasl-pair:a is not last\nssh-ed25519 BBB wasl-pair:ab\n"
        );
        let (out, removed) = rewrite_authorized(&out, "a", Some("new wasl-pair:a"));
        assert_eq!(removed, 0);
        assert!(out.ends_with("ssh-ed25519 BBB wasl-pair:ab\nnew wasl-pair:a\n"));
        let (out, _) = rewrite_authorized("no newline", "a", Some("n wasl-pair:a"));
        assert_eq!(out, "no newline\nn wasl-pair:a\n");
        let (out, removed) = rewrite_authorized("", "a", None);
        assert_eq!((out.as_str(), removed), ("", 0));
        assert_eq!(
            paired_hosts("x wasl-pair:a\ny wasl-pair:b\nz wasl-pair:a\nw wasl-pair:"),
            ["a", "b"]
        );
    }

    #[test]
    fn known_hosts_pin_under_the_alias() {
        let kh = known_hosts("b", &[ED.to_string(), format!("{ED} root@b")]).unwrap();
        assert_eq!(kh, format!("wasl-b {ED}\nwasl-b {ED}\n"));
        assert!(known_hosts("b", &[]).is_err());
        assert!(known_hosts("b", &["garbage".into()]).is_err());
    }

    #[test]
    fn openssh_versions_parse() {
        assert_eq!(
            parse_openssh_version("OpenSSH_9.6p1 Ubuntu-3ubuntu13.20, OpenSSL 3.0.13"),
            Some((9, 6))
        );
        assert_eq!(
            parse_openssh_version("OpenSSH_for_Windows_8.1p1, LibreSSL 3.0.2"),
            Some((8, 1))
        );
        assert_eq!(parse_openssh_version("OpenSSH_7.10"), Some((7, 10)));
        assert_eq!(parse_openssh_version("Sun_SSH_1.1"), None);
    }
}
