//! Bind, check, and pin an atom's arguments against their declared columns.

use std::collections::HashSet;
use std::sync::Arc;

use flowlog_common::Span;

use crate::Atom;
use crate::AtomArg;
use crate::DataType;
use crate::ParseError;
use crate::Variable;
use crate::VariantExpr;
use crate::error::grammar_bug;
use crate::pipeline::typecheck::env::DeclTypes;
use crate::pipeline::typecheck::env::UdfSigs;
use crate::pipeline::typecheck::primitive::Bindings;
use crate::pipeline::typecheck::primitive::expr::infer_variant;
use crate::pipeline::typecheck::primitive::expr::pin_variant;

/// Binds the variables of a positive atom. A positive atom is a binding site:
/// each variable takes the type of its column, or of its field in a pattern,
/// and a later use at a different type is a `TypeMismatch`. The variable of
/// an aggregate is the exception: the aggregate binds it, and an atom in
/// another one's braces only reads it, for [`check_atom`] to check. Const
/// arguments are only checked for family fit here, not pinned; [`pin_atom`]
/// does that, so a rule's whole binding map is built before any argument is
/// mutated.
pub(super) fn bind_atom(
    atom: &Atom,
    decls: &DeclTypes,
    bindings: &mut Bindings,
) -> Result<(), ParseError> {
    let typed_args = atom.arguments().iter().zip(declared_columns(atom, decls)?);
    for (arg, col_ty) in typed_args {
        match arg {
            AtomArg::Var(var) => bind_var(var, col_ty, atom.span(), bindings)?,
            AtomArg::Const(constant) => {
                if !constant.ty().fits(col_ty) {
                    return Err(ParseError::LiteralColumnMismatch {
                        span: atom.span(),
                        literal: constant.to_string(),
                        expected: col_ty.clone(),
                    });
                }
            }
            AtomArg::Pattern(pattern) => bind_pattern(pattern, atom.span(), bindings)?,
            AtomArg::Placeholder => {}
        }
    }
    Ok(())
}

/// Binds `var` to `ty`, the type of the place it fills in the atom at
/// `span`, unless it is the variable of an aggregate.
fn bind_var(
    var: &Variable,
    ty: &DataType,
    span: Span,
    bindings: &mut Bindings,
) -> Result<(), ParseError> {
    if matches!(var, Variable::Aggregate(_)) {
        return Ok(());
    }
    match bindings.get(var) {
        None => {
            bindings.insert(var.clone(), (ty.clone(), span));
        }
        Some((first_ty, first_span)) if first_ty != ty => {
            return Err(ParseError::TypeMismatch {
                var: var.clone(),
                first_ty: first_ty.clone(),
                first_span: *first_span,
                later_ty: ty.clone(),
                later_span: span,
            });
        }
        Some(_) => {}
    }
    Ok(())
}

/// Binds the variables that `pattern` binds in the atom at `span`
/// ([`VariantExpr::bound_vars`]), each to the type of its field.
fn bind_pattern(
    pattern: &VariantExpr,
    span: Span,
    bindings: &mut Bindings,
) -> Result<(), ParseError> {
    let typed_args = pattern.args().iter().zip(pattern.field_types()?);
    for (arg, field_type) in typed_args {
        if let Some(var) = arg.as_var() {
            bind_var(var, field_type, span, bindings)?;
        } else if let Some(inner) = arg.as_variant() {
            bind_pattern(inner, span, bindings)?;
        }
    }
    Ok(())
}

/// Binds the variables of a negative atom that `assigned` holds. A negative
/// atom binds nothing else, but an assignment defines such a variable for
/// the atom to read ([`FlowLogRule::assigned_vars`]), so the column it fills
/// gives it its type, as a positive atom's would. The first column seen
/// wins; [`check_atom`] then holds every other use to it.
///
/// [`FlowLogRule::assigned_vars`]: crate::FlowLogRule::assigned_vars
pub(super) fn bind_negated_atom(
    atom: &Atom,
    assigned: &HashSet<&Variable>,
    decls: &DeclTypes,
    bindings: &mut Bindings,
) -> Result<(), ParseError> {
    let typed_args = atom.arguments().iter().zip(declared_columns(atom, decls)?);
    for (arg, col_ty) in typed_args {
        if let AtomArg::Var(var) = arg
            && assigned.contains(var)
        {
            bindings
                .entry(var.clone())
                .or_insert_with(|| (col_ty.clone(), atom.span()));
        }
    }
    Ok(())
}

/// Checks the arguments of an atom, introducing nothing: a variable already
/// bound, by [`bind_atom`], [`bind_negated_atom`] or an aggregate, must match
/// this column's type, while an unbound one is left for the range-restriction
/// pass. Const arguments are checked for family fit, as in [`bind_atom`]. A
/// pattern is of its column's type, and its arguments of their fields'.
pub(super) fn check_atom(
    atom: &Atom,
    decls: &DeclTypes,
    bindings: &Bindings,
    udfs: &UdfSigs,
) -> Result<(), ParseError> {
    let typed_args = atom.arguments().iter().zip(declared_columns(atom, decls)?);
    for (arg, col_ty) in typed_args {
        match arg {
            AtomArg::Var(var) => {
                if let Some((bound_ty, bound_span)) = bindings.get(var)
                    && bound_ty != col_ty
                {
                    return Err(ParseError::TypeMismatch {
                        var: var.clone(),
                        first_ty: bound_ty.clone(),
                        first_span: *bound_span,
                        later_ty: col_ty.clone(),
                        later_span: atom.span(),
                    });
                }
            }
            AtomArg::Const(constant) => {
                if !constant.ty().fits(col_ty) {
                    return Err(ParseError::LiteralColumnMismatch {
                        span: atom.span(),
                        literal: constant.to_string(),
                        expected: col_ty.clone(),
                    });
                }
            }
            AtomArg::Pattern(pattern) => {
                let adt = DataType::Adt(Arc::clone(pattern.adt()?));
                if !col_ty.fits(&adt) {
                    return Err(ParseError::VariantPatternType {
                        span: pattern.span(),
                        variant: pattern.name().to_string(),
                        expected: adt,
                        found: col_ty.clone(),
                    });
                }
                infer_variant(pattern, bindings, udfs)?;
            }
            AtomArg::Placeholder => {}
        }
    }
    Ok(())
}

/// Pins every polymorphic const argument of `atom` to its declared column
/// type, and the literals in a pattern's arguments to their fields' types.
/// Call after [`bind_atom`] / [`check_atom`] has already validated the
/// family fit.
pub(super) fn pin_atom(
    atom: &mut Atom,
    decls: &DeclTypes,
    bindings: &Bindings,
    udfs: &UdfSigs,
) -> Result<(), ParseError> {
    let span = atom.span();
    let col_types: Vec<DataType> = {
        let Some(decl) = decls.get(atom.name()) else {
            return Err(grammar_bug(format!("atom `{}` not declared", atom.name())));
        };
        decl.clone()
    };
    let typed_args = atom.arguments_mut().iter_mut().zip(col_types.iter());
    for (arg, col_ty) in typed_args {
        match arg {
            AtomArg::Const(constant) => {
                if constant.is_polymorphic() {
                    constant.pin(col_ty.clone(), span)?;
                }
            }
            AtomArg::Pattern(pattern) => pin_variant(pattern, bindings, udfs)?,
            AtomArg::Var(_) | AtomArg::Placeholder => {}
        }
    }
    Ok(())
}

/// The declared column types of `atom`'s relation, one per argument.
/// `AtomArity` if the atom's argument count differs from its `.decl`;
/// `grammar_bug` if the relation is undeclared, which assembly rules out.
pub(super) fn declared_columns<'a>(
    atom: &Atom,
    decls: &'a DeclTypes,
) -> Result<&'a [DataType], ParseError> {
    let decl = decls
        .get(atom.name())
        .ok_or_else(|| grammar_bug(format!("atom `{}` not declared", atom.name())))?;
    if atom.arity() != decl.len() {
        return Err(ParseError::AtomArity {
            span: atom.span(),
            rel: atom.raw_name().to_string(),
            expected: decl.len(),
            found: atom.arity(),
        });
    }
    Ok(decl)
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use crate::AtomArg;
    use crate::Constant;
    use crate::DataType;
    use crate::ParseError;
    use crate::Predicate;
    use crate::test_harness::checked;

    /// Body-positive atom literal: `Flag(5)` with `.decl Flag(x: int8)` must
    /// pin `5` to `Int8(5)` via `pin_atom`. If that pass becomes a no-op,
    /// catalog calls `data_type()` on a polymorphic `Int` and panics.
    #[test]
    fn body_atom_const_pinned_to_declared_column_width() {
        let src = "\
            .decl Item(x: int8)\n\
            .decl Flag(x: int8)\n\
            .decl Out(x: int8)\n\
            .input Item(IO=\"file\", filename=\"Item.csv\", delimiter=\",\")\n\
            .input Flag(IO=\"file\", filename=\"Flag.csv\", delimiter=\",\")\n\
            .output Out\n\
            Out(x) :- Item(x), Flag(5).\n";
        let program = checked(src).expect("type-check should succeed");
        let rule = &program.rules()[0];
        let flag_atom = match &rule.rhs()[1] {
            Predicate::PositiveAtom(a) => a,
            other => panic!("expected Flag atom, got {other:?}"),
        };
        match &flag_atom.arguments()[0] {
            AtomArg::Const(c) => assert_eq!(c, &Constant::new(DataType::Int8, "5")),
            other => panic!("expected Const, got {other:?}"),
        }
    }

    /// A body atom whose argument count disagrees with its `.decl` is a user
    /// error, whichever way it is wrong and wherever the atom sits: too few
    /// arguments must not type-check, and too many must not surface as an
    /// internal error.
    // Cases: body, (expected, found).
    #[rstest]
    #[case("Edge(x)", (2, 1))]
    #[case("Edge(x, y, z)", (2, 3))]
    #[case("Edge(x, y), !Edge(y)", (2, 1))]
    #[case("Edge(x, y), !Edge(y, x, x)", (2, 3))]
    #[case("Edge(x, y), n = count : { Edge(x) }", (2, 1))]
    fn body_atom_arity_mismatch_is_rejected(
        #[case] body: &str,
        #[case] (expected, found): (usize, usize),
    ) {
        let src = format!(
            ".decl Edge(a: int32, b: int32)\n\
             .decl Out(a: int32)\n\
             .input Edge(IO=\"file\", filename=\"Edge.csv\", delimiter=\",\")\n\
             .output Out\n\
             Out(x) :- {body}.\n"
        );
        match checked(&src) {
            Err(ParseError::AtomArity {
                rel,
                expected: e,
                found: f,
                ..
            }) => assert_eq!((rel.as_str(), e, f), ("Edge", expected, found)),
            other => panic!("expected AtomArity, got {other:?}"),
        }
    }

    #[test]
    fn body_atom_matching_decl_arity_is_accepted() {
        let src = "\
            .decl Edge(a: int32, b: int32)\n\
            .decl Out(a: int32)\n\
            .input Edge(IO=\"file\", filename=\"Edge.csv\", delimiter=\",\")\n\
            .output Out\n\
            Out(x) :- Edge(x, y), !Edge(y, x).\n";
        checked(src).expect("matching arity should type-check");
    }
}
