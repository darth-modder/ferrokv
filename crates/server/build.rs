use std::process::Command;

fn output(command: &mut Command, fallback: &str) -> String {
    command
        .output()
        .ok()
        .filter(|output| output.status.success())
        .map(|output| String::from_utf8_lossy(&output.stdout).trim().to_string())
        .filter(|value| !value.is_empty())
        .unwrap_or_else(|| fallback.to_string())
}

fn main() {
    println!("cargo:rerun-if-changed=../../.git/HEAD");
    println!("cargo:rerun-if-changed=../../.git/index");

    let git_sha = output(
        Command::new("git").args(["rev-parse", "--short=8", "HEAD"]),
        "00000000",
    );
    let dirty = Command::new("git")
        .args(["status", "--porcelain"])
        .output()
        .ok()
        .filter(|output| output.status.success())
        .is_some_and(|output| !output.stdout.is_empty());
    let dirty = u8::from(dirty);
    let rustc = output(Command::new("rustc").arg("--version"), "rustc 0.0.0");
    let rustc_version = rustc
        .strip_prefix("rustc ")
        .and_then(|version| version.split_whitespace().next())
        .unwrap_or("0.0.0");

    let mut build_id = 0xcbf29ce484222325_u64;
    for byte in git_sha.bytes().chain([dirty]) {
        build_id = (build_id ^ u64::from(byte)).wrapping_mul(0x100000001b3);
    }

    println!("cargo:rustc-env=FERROKV_GIT_SHA1={git_sha}");
    println!("cargo:rustc-env=FERROKV_GIT_DIRTY={dirty}");
    println!("cargo:rustc-env=FERROKV_BUILD_ID={build_id:016x}");
    println!("cargo:rustc-env=FERROKV_RUSTC_VERSION={rustc_version}");
}
