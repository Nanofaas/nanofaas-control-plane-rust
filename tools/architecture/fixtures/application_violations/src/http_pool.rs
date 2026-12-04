use crate::invocation::Invocation;
use crate::java_text::java_is_blank;

pub fn transport(value: &str) -> bool {
    java_is_blank(value)
}
