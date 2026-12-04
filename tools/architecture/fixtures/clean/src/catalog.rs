use crate::java_text::java_is_blank;
use crate::resolve::validate_spec;

pub fn valid(value: &str) -> bool {
    java_is_blank(value) || validate_spec()
}
