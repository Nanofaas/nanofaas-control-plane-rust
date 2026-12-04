// Syntax fixture; deliberately includes a feature branch and test-only branch.
pub fn ordinary(x: Option<u32>) -> u32 {
    if let Some(y) = x { y } else { 0 }
}
#[cfg(feature = "extra")]
pub fn conditional(x: bool) -> u32 { if x { 1 } else { 2 } }
#[cfg(test)]
fn test_only(x: bool) { if x { assert!(x); } }
macro_rules! hidden { () => { fn expanded() { if true {} } }; }
hidden!();
