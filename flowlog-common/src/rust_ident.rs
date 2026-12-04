//! What Rust lets a name be, for the names generated code takes from the
//! program: whether one can be an identifier as it stands, and whether it
//! is a primitive type's.

/// Returns `true` if `name` can be written as a Rust identifier as it
/// stands: it has an identifier's shape and is no keyword.
///
/// `syn` decides, so that the answer agrees with the parser that reads
/// the generated Rust, where a keyword list kept here could drift from it.
#[must_use]
pub fn is_plain_rust_ident(name: &str) -> bool {
    // `syn` reads `gen` as an identifier, the one keyword the 2024 edition
    // added: generated crates are of that edition, and rustc refuses the
    // word there.
    name != "gen" && syn::parse_str::<syn::Ident>(name).is_ok()
}

/// Rust's primitive types, by the Rust Reference's "Types" chapter. A
/// release that adds a primitive adds it here.
const PRIMITIVE_TYPES: [&str; 19] = [
    "bool", "char", "f128", "f16", "f32", "f64", "i128", "i16", "i32", "i64", "i8", "isize", "str",
    "u128", "u16", "u32", "u64", "u8", "usize",
];

/// Returns `true` if `name` is a Rust primitive type's. An item of that
/// name changes what the code beside it means by the word, which a derive
/// expanding there does not expect.
#[must_use]
pub fn is_rust_primitive_type(name: &str) -> bool {
    PRIMITIVE_TYPES.contains(&name)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_name_that_is_no_keyword_is_a_plain_identifier() {
        for name in ["Sign", "_private", "union", "Type", "str"] {
            assert!(is_plain_rust_ident(name), "{name}");
        }
    }

    #[test]
    fn a_keyword_or_a_malformed_name_is_no_plain_identifier() {
        for name in ["type", "Self", "abstract", "gen", "a.b", "1x", ""] {
            assert!(!is_plain_rust_ident(name), "{name}");
        }
    }

    #[test]
    fn every_listed_primitive_is_a_primitive_type() {
        for name in PRIMITIVE_TYPES {
            assert!(is_rust_primitive_type(name), "{name}");
        }
    }

    /// Only the exact word is a primitive's name, and a keyword is none.
    #[test]
    fn a_name_outside_the_list_is_no_primitive_type() {
        for name in ["Str", "string", "int32", "type", ""] {
            assert!(!is_rust_primitive_type(name), "{name}");
        }
    }
}
