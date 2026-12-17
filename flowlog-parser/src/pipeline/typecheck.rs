//! Type-checks every rule and pins every polymorphic literal to the concrete
//! width its context implies.
//! # Two jobs
//!
//! - **Check.** Reject programs whose types don't line up.
//! - **Pin literals.** Every `Constant::Int(_)` / `Float(_)`
//!   placeholder from the parser is rewritten in place to its concrete
//!   counterpart via [`Constant::pin`](crate::Constant::pin). After
//!   [`check_program`] returns `Ok`, no polymorphic literal survives
//!   anywhere in the program: catalog, planner, and codegen can call
//!   `data_type()` unconditionally.
//!
//! # What we reject
//!
//! Primitive checks (Pass 1):
//! - A variable bound to one type then reused as another (`A(x, _), B(x, _)`
//!   disagreeing on column 0).
//! - Mixing concrete types in arithmetic or comparison (`Int32 + Float64`;
//!   `x = s` for `x: Int32, s: String`).
//! - An operator on an incompatible type: `+-*/%` on `Bool`/`String`, ordering
//!   `<`/`>` on `Bool`, `match`/`contains` on non-strings, or a built-in arg
//!   outside its allowed set (`cat(1, 2)`).
//! - A constant whose family doesn't match the column (`5.0` into `Int32`,
//!   `"x"` into `Bool`), or whose value doesn't fit the width its context
//!   pins it to (`300` into an `Int8` column).
//! - An operand cast to another primitive root (`as(1, f64)`,
//!   `as(strlen(s), int64)` as `strlen` gives `Int32`, or `as((x,), T)` for
//!   an `Int32` `x` and an `Int64` field): `as()` converts nothing at
//!   runtime.
//! - UDF calls that are undeclared, wrong-arity, or of the wrong arg family.
//! - `ord(s)` used without `--str-intern`.
//! - `sum`/`mean`/`min`/`max` over a non-numeric input, or an output type that
//!   contradicts the op.
//! - Tuple misuse: `_` in a construct (`(a, _)`), wrong field count or type,
//!   or destructuring a non-tuple.
//! - A body atom whose arity doesn't match the relation's `.decl`.
//! - A head whose arity or column type doesn't match the relation's `.decl`.
//!
//! Subtype and cast checks (Pass 2):
//! - Sibling subtypes joined at one variable or compared (`x: UserId` with
//!   `x: ProductId`, both `<: number`).
//! - Narrowing parent -> subtype in a head without `as()` (a `number` into a
//!   `UserId` column).
//! - `as(e, T)` where `e` is a variable or a cast whose primitive root
//!   differs from `T`'s, in an expression Pass 1 gave no type. Assembly
//!   already rejected an undeclared `T`.
//!
//! Pass 1 also checks the value of an assignment whose variable a rule does
//! not read, against the body of that rule. Nothing computes such a value,
//! so it never changes a type the program computes with.
//!
//! # What we allow
//!
//! - Integer literals fit any integer column (`Int8`..`UInt64`), floats any
//!   float column; the width is fixed by context, such as a column or a cast
//!   (`as(1, int64)` is an `Int64` literal, as is the field of
//!   `as((1,), T)` for an `Int64` field), and written back by
//!   [`Constant::pin`](crate::Constant::pin).
//! - Implicit widening subtype -> parent in a head column, no `as()` needed
//!   (`UserId` into a `number` column).
//! - `as(e, T)` between types sharing a primitive root (two `<: number`
//!   subtypes); the cast is stripped after checking.
//! - Unbound variables in negated atoms, comparisons, or UDF calls: reported
//!   separately by the range-restriction pass, not here.

mod env;
mod lower;
mod primitive;
mod subtype;

use flowlog_common::Config;

use self::env::PrimitiveEnv;
use self::env::SubtypeEnv;
use crate::ParseError;
use crate::Program;

/// Type-checks every rule and pins each polymorphic literal to its concrete
/// width. Stops at the first failure; on `Ok(())` the program's literals are
/// fully concrete and subtype rules have been enforced.
///
/// Runs two passes: Pass 1 (`primitive`) checks primitive `DataType`s and
/// pins literals; Pass 2 (`subtype`) enforces subtype rules. `as()` casts
/// are then stripped (`lower`) and the values that nothing reads dropped,
/// having nothing left to say. `config` gates config-dependent builtins
/// (`ord`) and is updated with `ord`'s serial-load requirement.
pub fn check_program(program: &mut Program, config: &mut Config) -> Result<(), ParseError> {
    let env = PrimitiveEnv::from_program(program);
    primitive::check_and_pin(program, &env, config)?;
    subtype::check(program.rules(), &SubtypeEnv::from_program(program))?;
    for rule in program.rules_mut() {
        rule.set_unread_values(Vec::new());
    }
    lower::lower_casts(program);
    Ok(())
}

// =============================================================================
// Tests
// =============================================================================

#[cfg(test)]
mod tests {
    use crate::test_harness::checked;

    /// A program that type-checks holds no `as()`: each cast is stripped
    /// once the subtype pass has read it.
    #[test]
    fn a_checked_program_holds_no_cast() {
        let src = "\
            .type UserId <: number\n\
            .decl Plain(x: number)\n.input Plain\n\
            .decl OnlyUsers(u: UserId)\n.output OnlyUsers\n\
            OnlyUsers(as(x, UserId)) :- Plain(x).\n";
        let program = checked(src).expect("type-checks");
        assert_eq!(program.rules()[0].to_string(), "onlyusers(x) :- Plain(x).");
    }

    /// An unread value may hold a literal without a width, which no later
    /// stage accepts.
    #[test]
    fn a_checked_program_holds_no_unread_value() {
        let src = "\
            .decl Plain(x: number)\n.input Plain\n\
            .decl Out(x: number)\n.output Out\n\
            Out(x) :- Plain(x), t = 1.\n";
        let program = checked(src).expect("type-checks");
        assert!(program.rules()[0].unread_values().is_empty());
    }
}
