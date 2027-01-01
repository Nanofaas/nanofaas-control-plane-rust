#[allow(dead_code)]
#[path = "../../tools/xtask/src/modules.rs"]
mod modules;

fn main() {
    println!("cargo:rerun-if-changed=../../tools/xtask/src/modules.rs");
    println!("cargo:rustc-check-cfg=cfg(managed_deployment)");
    println!("cargo:rerun-if-changed=.selected-modules");
    if std::env::var_os("CARGO_FEATURE_RECIPE").is_none() {
        return;
    }
    let modules = std::fs::read_to_string(".selected-modules").expect(
        "The CLI requires a recipe. Use ./gradlew assembleRecipeCli -Precipe=recipes/cli-core.yaml",
    );
    if modules.lines().any(modules::is_deployment_provider) {
        println!("cargo:rustc-cfg=managed_deployment");
    }
}
