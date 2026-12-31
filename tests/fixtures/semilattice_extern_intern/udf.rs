use std::collections::BTreeSet;

/// The union of two `+`-separated lists of tags, sorted, each tag once.
pub fn tags(held: &mut String, new: &str) {
    let all: BTreeSet<&str> = held.split('+').chain(new.split('+')).collect();
    let all: Vec<&str> = all.into_iter().collect();
    *held = all.join("+");
}
