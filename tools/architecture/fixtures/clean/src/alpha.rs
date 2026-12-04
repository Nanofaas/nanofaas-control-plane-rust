use crate::java_text::java_is_blank;

pub fn check(value: &str) -> bool {
    java_is_blank(value)
}
