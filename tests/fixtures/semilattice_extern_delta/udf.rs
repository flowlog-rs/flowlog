use super::adt::Val;

/// Two different constants merge to `Top`, which takes in anything.
pub fn join(held: &mut Val, new: &Val) {
    if held != new {
        *held = Val::Top;
    }
}
