/// Byte length, where the built-in `strlen` counts characters.
pub fn byte_len(s: String) -> i32 {
    s.len() as i32
}

/// Integer to label
pub fn to_label(n: i32) -> String {
    if n < 50 { format!("low_{}", n) }
    else if n < 150 { format!("mid_{}", n) }
    else { format!("high_{}", n) }
}

/// Format with tag
pub fn tag(id: i32, name: String) -> String {
    format!("{}:{}", id, name)
}

/// Score from name length and price
pub fn score(name: String, price: i32) -> i32 {
    name.len() as i32 * 10 + price
}
