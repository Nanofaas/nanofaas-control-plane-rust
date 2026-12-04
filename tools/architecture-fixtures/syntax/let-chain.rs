// Valid Rust 2024 syntax; old tree-sitter grammars may not understand it.
pub fn chained(x: Option<u32>) -> bool {
    if let Some(y) = x && y > 0 { true } else { false }
}
