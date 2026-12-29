fn main() {
    println!("cargo:rustc-check-cfg=cfg(composed_modules)");
    println!("cargo:rerun-if-changed=.selected-modules");
    if std::path::Path::new(".selected-modules").is_file() {
        println!("cargo:rustc-cfg=composed_modules");
    }
}
