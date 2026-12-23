//! Records the target triple the binary is built for (`DaemonIdentity::target`).

fn main() {
    println!(
        "cargo:rustc-env=WASL_TARGET={}",
        std::env::var("TARGET").unwrap_or_default()
    );
}
