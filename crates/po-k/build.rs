//! Where the dashboard comes from: `POK_WEB_DIST` if set (a program that
//! builds po-k as a dependency builds the dashboard elsewhere), else
//! `crates/pok-web/dist` (`mise run web`). Missing is fine: the binary then
//! says it was built without one.

fn main() {
    println!("cargo:rerun-if-env-changed=POK_WEB_DIST");
    let dist = std::env::var("POK_WEB_DIST")
        .ok()
        .filter(|v| !v.trim().is_empty())
        .unwrap_or_else(|| format!("{}/../pok-web/dist", std::env::var("CARGO_MANIFEST_DIR").expect("cargo sets it")));
    // A rebuilt dashboard has new file names; embed those.
    if std::path::Path::new(&dist).is_dir() {
        println!("cargo:rerun-if-changed={dist}");
    }
    println!("cargo:rustc-env=POK_WEB_DIST={dist}");
}
