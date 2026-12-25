//! OpenSSH for Windows reads the keys of a member of Administrators from one machine-wide file
//! (`%PROGRAMDATA%\ssh\administrators_authorized_keys`, by the `Match Group administrators`
//! block of its default `sshd_config`), not from the user's own `authorized_keys`. A pairing
//! for such a login must write that file, which only an elevated process may: it says so
//! (`needs_elevation`) rather than writing the user's file, which sshd would never read.

use std::path::{Path, PathBuf};

/// The SID of the built-in Administrators group.
const ADMINISTRATORS_SID: &str = "S-1-5-32-544";

/// Whether `whoami /groups` output lists the Administrators group. Membership is what sshd's
/// `Match Group` tests, elevated or not (a filtered token lists it "for deny only").
pub(crate) fn lists_administrators(whoami_groups: &str) -> bool {
    whoami_groups.contains(ADMINISTRATORS_SID)
}

/// The `AuthorizedKeysFile` of an active `Match Group administrators` block of `sshd_config`
/// text, with `__PROGRAMDATA__` replaced by `programdata`. `None` when there is no such block
/// (the administrator's own `authorized_keys` then applies) or it names no file.
pub(crate) fn admin_keys_file(sshd_config: &str, programdata: &Path) -> Option<PathBuf> {
    let mut in_block = false;
    for raw in sshd_config.lines() {
        let line = raw.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let (keyword, rest) = line
            .split_once(|c: char| c.is_whitespace() || c == '=')
            .map_or((line, ""), |(k, r)| {
                (k, r.trim_start_matches([' ', '\t', '=']))
            });
        if keyword.eq_ignore_ascii_case("Match") {
            let words: Vec<&str> = rest.split_whitespace().collect();
            in_block = matches!(words.as_slice(), [g, who]
                if g.eq_ignore_ascii_case("Group") && who.eq_ignore_ascii_case("administrators"));
            continue;
        }
        if in_block && keyword.eq_ignore_ascii_case("AuthorizedKeysFile") {
            let file = rest.split_whitespace().next()?.trim_matches('"');
            let pd = programdata.to_string_lossy();
            return Some(PathBuf::from(file.replace("__PROGRAMDATA__", &pd)));
        }
    }
    None
}

/// On Windows, the file this login's pairing lines must go to when it is an administrator under
/// an `sshd_config` that sends administrators to a machine-wide file; `None` otherwise (and
/// always on other systems).
pub async fn detect_admin_keys() -> Option<PathBuf> {
    if !cfg!(windows) {
        return None;
    }
    let programdata = std::env::var_os("PROGRAMDATA")
        .filter(|d| !d.is_empty())
        .map_or_else(|| PathBuf::from(r"C:\ProgramData"), PathBuf::from);
    let config = std::fs::read_to_string(programdata.join("ssh").join("sshd_config")).ok()?;
    let file = admin_keys_file(&config, &programdata)?;
    let out = wasit_process::command("whoami")
        .arg("/groups")
        .stdin(std::process::Stdio::null())
        .output()
        .await
        .ok()?;
    lists_administrators(&wasit_process::decode_console_output(&out.stdout)).then_some(file)
}

#[cfg(test)]
mod tests {
    use super::*;

    const DEFAULT: &str = "# sshd_config\nAuthorizedKeysFile .ssh/authorized_keys\nSubsystem sftp sftp-server.exe\n\nMatch Group administrators\n       AuthorizedKeysFile __PROGRAMDATA__/ssh/administrators_authorized_keys\n";

    #[test]
    fn the_default_windows_config_sends_administrators_to_the_machine_file() {
        assert_eq!(
            admin_keys_file(DEFAULT, Path::new(r"C:\ProgramData")),
            Some(PathBuf::from(
                r"C:\ProgramData/ssh/administrators_authorized_keys"
            ))
        );
    }

    #[test]
    fn a_commented_or_other_block_does_not() {
        let commented = DEFAULT.replace("Match Group", "#Match Group").replace(
            "       AuthorizedKeysFile __PROGRAMDATA__",
            "#       AuthorizedKeysFile __PROGRAMDATA__",
        );
        assert_eq!(admin_keys_file(&commented, Path::new("C:")), None);
        let other = DEFAULT.replace("Match Group administrators", "Match User admin");
        assert_eq!(admin_keys_file(&other, Path::new("C:")), None);
        let ended =
            "Match Group administrators\nX11Forwarding no\nMatch all\nAuthorizedKeysFile x\n";
        assert_eq!(admin_keys_file(ended, Path::new("C:")), None);
        assert_eq!(
            admin_keys_file(
                "match group Administrators\nauthorizedkeysfile=C:/k\n",
                Path::new("C:")
            ),
            Some(PathBuf::from("C:/k"))
        );
    }

    #[test]
    fn membership_is_read_from_whoami() {
        let member = "BUILTIN\\Administrators   Alias   S-1-5-32-544   Group used for deny only\n";
        assert!(lists_administrators(member));
        assert!(!lists_administrators(
            "BUILTIN\\Users   Alias   S-1-5-32-545   Mandatory group\n"
        ));
    }
}
