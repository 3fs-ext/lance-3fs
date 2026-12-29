// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

use std::path::PathBuf;

fn main() {
    let manifest_dir = PathBuf::from(std::env::var("CARGO_MANIFEST_DIR").unwrap());
    let upstream = manifest_dir.join("../../lance/Cargo.toml");
    println!("cargo:rerun-if-changed={}", upstream.display());
    let content = std::fs::read_to_string(&upstream).expect("read upstream lance/Cargo.toml");
    let mut in_workspace_package = false;
    let mut version = None;
    for line in content.lines() {
        let line = line.trim();
        if line.starts_with('[') {
            in_workspace_package = line == "[workspace.package]";
            continue;
        }
        if in_workspace_package
            && let Some(rest) = line.strip_prefix("version")
            && let Some((_, rhs)) = rest.split_once('=')
        {
            version = Some(rhs.trim().trim_matches('"').to_string());
            break;
        }
    }
    let version = version.expect("workspace.package.version not found in upstream Cargo.toml");
    let out_dir = PathBuf::from(std::env::var("OUT_DIR").unwrap());
    let generated = format!(
        "pub const LANCE_UPSTREAM_VERSION: &str = {version:?};\npub const PROVIDER_CAPSULE_NAME: &std::ffi::CStr = c\"lance_storage_provider.v{version}\";\n"
    );
    std::fs::write(out_dir.join("capsule_meta.rs"), generated).unwrap();
    println!("cargo:rustc-env=LANCE_UPSTREAM_VERSION={version}");
}
