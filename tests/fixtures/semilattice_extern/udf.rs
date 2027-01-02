use super::adt::Val;

/// Two different constants merge to `Top`, which takes in anything.
pub fn join(held: &mut Val, new: &Val) {
    if held != new {
        *held = Val::Top;
    }
}

/// The greatest common divisor of two positive numbers.
pub fn gcd(held: &mut i32, new: &i32) {
    let mut other = *new;
    while other != 0 {
        (*held, other) = (other, *held % other);
    }
}

/// The smallest range that holds both.
pub fn hull(held: &mut (i32, i32), new: &(i32, i32)) {
    held.0 = held.0.min(new.0);
    held.1 = held.1.max(new.1);
}
