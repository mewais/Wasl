use serde_json::json;

use wasl_proto::daemon::*;

const TARGET: &str = "x86_64-unknown-linux-gnu";

fn part(version: &str) -> PartIdentity {
    PartIdentity {
        version: version.to_string(),
        satisfies: Vec::new(),
    }
}

fn part_sat(version: &str, satisfies: &[&str]) -> PartIdentity {
    PartIdentity {
        version: version.to_string(),
        satisfies: satisfies.iter().map(|s| s.to_string()).collect(),
    }
}

fn identity(
    core: &str,
    build: &str,
    parts: impl IntoIterator<Item = (&'static str, PartIdentity)>,
) -> DaemonIdentity {
    DaemonIdentity {
        core: core.to_string(),
        build: build.to_string(),
        target: TARGET.to_string(),
        parts: parts
            .into_iter()
            .map(|(name, part)| (name.to_string(), part))
            .collect(),
    }
}

#[test]
fn missing_part_keeps_running() {
    let running = identity("1.0.0", "build-a", [("marsad.host", part("1.0.0"))]);
    let new = identity("1.0.0", "build-b", []);

    assert_eq!(
        may_replace(&new, &running, ReplacePolicy::Automatic),
        Verdict::Keep(KeepWhy::MissingPart("marsad.host".into()))
    );
}

#[test]
fn missing_part_beats_newer_core_first_match() {
    let running = identity("1.0.0", "build-a", [("marsad.host", part("1.0.0"))]);
    let new = identity("2.0.0", "build-b", []);

    assert_eq!(
        may_replace(&new, &running, ReplacePolicy::Automatic),
        Verdict::Keep(KeepWhy::MissingPart("marsad.host".into()))
    );
}

#[test]
fn older_part_keeps_running() {
    let running = identity("1.0.0", "build-a", [("marsad.host", part("1.1.0"))]);
    let new = identity("1.0.0", "build-b", [("marsad.host", part("1.0.0"))]);

    assert_eq!(
        may_replace(&new, &running, ReplacePolicy::Automatic),
        Verdict::Keep(KeepWhy::OlderPart("marsad.host".into()))
    );
}

#[test]
fn older_core_keeps_running() {
    let running = identity("1.1.0", "build-a", []);
    let new = identity("1.0.0", "build-b", []);

    assert_eq!(
        may_replace(&new, &running, ReplacePolicy::Automatic),
        Verdict::Keep(KeepWhy::OlderCore)
    );
}

#[test]
fn unordered_versions_depend_on_policy() {
    let running = identity("alpha", "build-a", []);
    let new = identity("beta", "build-b", []);

    assert_eq!(
        may_replace(&new, &running, ReplacePolicy::Automatic),
        Verdict::Keep(KeepWhy::Unordered)
    );
    assert_eq!(
        may_replace(&new, &running, ReplacePolicy::Provisioning),
        Verdict::Replace(ReplaceWhy::DifferentBuild)
    );
}

#[test]
fn newer_core_replaces_running() {
    let running = identity("1.0.0", "build-a", []);
    let new = identity("1.1.0", "build-b", []);

    assert_eq!(
        may_replace(&new, &running, ReplacePolicy::Automatic),
        Verdict::Replace(ReplaceWhy::NewerCore)
    );
}

#[test]
fn newer_part_replaces_running() {
    let running = identity("1.0.0", "build-a", [("marsad.host", part("1.0.0"))]);
    let new = identity("1.0.0", "build-b", [("marsad.host", part("1.1.0"))]);

    assert_eq!(
        may_replace(&new, &running, ReplacePolicy::Automatic),
        Verdict::Replace(ReplaceWhy::NewerPart("marsad.host".into()))
    );
}

#[test]
fn adds_part_replaces_running() {
    let running = identity("1.0.0", "build-a", []);
    let new = identity("1.0.0", "build-b", [("marsad.hub", part("1.0.0"))]);

    assert_eq!(
        may_replace(&new, &running, ReplacePolicy::Automatic),
        Verdict::Replace(ReplaceWhy::AddsPart("marsad.hub".into()))
    );
}

#[test]
fn all_equal_keeps_under_automatic() {
    let running = identity("1.2.3", "build-a", [("marsad.host", part("1.0.0"))]);
    let new = running.clone();

    assert_eq!(
        may_replace(&new, &running, ReplacePolicy::Automatic),
        Verdict::Keep(KeepWhy::Same)
    );
}

#[test]
fn provisioning_same_version_different_build_replaces() {
    let running = identity("1.2.3", "build-a", [("marsad.host", part("1.0.0"))]);
    let new = identity("1.2.3", "build-b", [("marsad.host", part("1.0.0"))]);

    assert_eq!(
        may_replace(&new, &running, ReplacePolicy::Provisioning),
        Verdict::Replace(ReplaceWhy::DifferentBuild)
    );
}

#[test]
fn provisioning_same_build_keeps() {
    let running = identity("1.2.3", "build-a", [("marsad.host", part("1.0.0"))]);
    let new = running.clone();

    assert_eq!(
        may_replace(&new, &running, ReplacePolicy::Provisioning),
        Verdict::Keep(KeepWhy::Same)
    );
}

#[test]
fn semver_build_metadata_is_ignored() {
    let running = identity("1.2.3+abc", "build-a", [("marsad.host", part("1.0.0"))]);
    let new = identity("1.2.3+def", "build-a", [("marsad.host", part("1.0.0"))]);

    assert_eq!(
        may_replace(&new, &running, ReplacePolicy::Automatic),
        Verdict::Keep(KeepWhy::Same)
    );
}

#[test]
fn plain_wasl_does_not_replace_marsad_build() {
    let running = identity(
        "1.0.0",
        "build-a",
        [("marsad.host", part_sat("1.0.0", &["pre-identity"]))],
    );
    let new = identity("1.1.0", "build-b", []);

    assert_eq!(
        may_replace(&new, &running, ReplacePolicy::Automatic),
        Verdict::Keep(KeepWhy::MissingPart("marsad.host".into()))
    );
}

#[test]
fn marsad_agent_replaces_pre_identity_daemon() {
    let running = identity("0.3.0", "build-old", [("pre-identity", part("0.3.0"))]);
    let new = identity(
        "0.4.0",
        "build-new",
        [("marsad.host", part_sat("0.4.0", &["pre-identity"]))],
    );

    assert_eq!(
        may_replace(&new, &running, ReplacePolicy::Automatic),
        Verdict::Replace(ReplaceWhy::NewerPart("marsad.host".into()))
    );
}

#[test]
fn identity_of_old_daemon_info_infers_pre_identity_part() {
    let old_info = json!({
        "version": {"version": "0.3.0", "build": "abc", "target": TARGET},
        "host_id": "h",
        "hub": true,
        "data_dir": "/data",
        "pid": 7,
        "exe": "/exe",
        "socket": "/sock"
    });

    let expected = identity("0.3.0", "abc", [("pre-identity", part("abc"))]);

    assert_eq!(identity_of(&old_info), Some(expected));
}

#[test]
fn identity_of_new_daemon_info_returns_identity_field() {
    let identity_value = json!({
        "core": "1.0.0",
        "build": "build-a",
        "target": TARGET,
        "parts": {
            "marsad.host": {"version": "1.0.0", "satisfies": ["pre-identity"]}
        }
    });

    let info = json!({
        "identity": identity_value,
        "host_id": "h",
        "machine": "m",
        "data_dir": "/data",
        "pid": 9,
        "exe": "/exe",
        "socket": "/sock",
        "parts": {}
    });

    let expected = identity(
        "1.0.0",
        "build-a",
        [("marsad.host", part_sat("1.0.0", &["pre-identity"]))],
    );

    assert_eq!(identity_of(&info), Some(expected));
}

#[test]
fn shutdown_request_defaults_to_requested() {
    let req: ShutdownRequest = serde_json::from_value(json!({})).unwrap();
    assert!(matches!(req.reason, ShutdownReason::Requested));
}

#[test]
fn serde_round_trips_event_and_reason() {
    let id = identity("1.0.0", "build-a", [("marsad.host", part("1.0.0"))]);

    let reason = ShutdownReason::Replace { by: id.clone() };
    let reason_value = serde_json::to_value(&reason).unwrap();
    let back_reason: ShutdownReason = serde_json::from_value(reason_value).unwrap();
    assert_eq!(back_reason, reason);

    let ev = DaemonEvent::Restarting { by: id };
    let ev_value = serde_json::to_value(&ev).unwrap();
    let back_ev: DaemonEvent = serde_json::from_value(ev_value).unwrap();
    assert_eq!(back_ev, ev);
}
