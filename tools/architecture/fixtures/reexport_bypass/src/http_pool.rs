use crate::java_text::java_is_blank;

pub fn transport_name(value: &str) -> bool {
    java_is_blank(value)
}
