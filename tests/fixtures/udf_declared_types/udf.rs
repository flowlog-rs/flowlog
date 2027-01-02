use super::adt::Val;

/// Two different constants merge to `Top`, which takes in anything.
pub fn join(held: &mut Val, new: &Val) {
    if held != new {
        *held = Val::Top;
    }
}

/// The sum of two constants, or `Top` if either operand is.
pub fn plus(a: Val, b: Val) -> Val {
    match (a, b) {
        (Val::Cst(a), Val::Cst(b)) => Val::Cst(a + b),
        (Val::Top, _) | (_, Val::Top) => Val::Top,
    }
}

/// Returns `true` if the variable may hold zero.
pub fn may_be_zero(v: Val) -> bool {
    matches!(v, Val::Top | Val::Cst(0))
}

/// The range both hold, which is empty when `lo` is not below `hi`.
pub fn clip(a: (i32, i32), b: (i32, i32)) -> (i32, i32) {
    (a.0.max(b.0), a.1.min(b.1))
}

pub fn width(r: (i32, i32)) -> i32 {
    r.1 - r.0
}
