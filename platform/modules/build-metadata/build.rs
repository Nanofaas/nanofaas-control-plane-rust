use std::{env, fs, path::PathBuf};

fn main() {
    println!("cargo:rerun-if-env-changed=PROFILE");
    println!("cargo:rerun-if-env-changed=OPT_LEVEL");
    let out_dir = PathBuf::from(env::var("OUT_DIR").expect("OUT_DIR"));
    let render = |name: &str| match env::var(name) {
        Ok(value) if !value.trim().is_empty() => format!("Some({value:?})"),
        _ => "None".to_string(),
    };
    let source = format!(
        "pub const PROFILE: Option<&str> = {};\npub const OPT_LEVEL: Option<&str> = {};\n",
        render("PROFILE"),
        render("OPT_LEVEL")
    );
    fs::write(out_dir.join("build_profile.rs"), source).expect("write profile constants");
}
