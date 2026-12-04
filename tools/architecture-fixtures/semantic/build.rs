fn main() {
    let path = std::path::PathBuf::from(std::env::var_os("OUT_DIR").unwrap());
    std::fs::write(
        path.join("generated.rs"),
        "pub fn from_build() -> crate::provider::Token { crate::provider::Token }",
    )
    .unwrap();
    println!("cargo:rerun-if-changed=build.rs");
}
