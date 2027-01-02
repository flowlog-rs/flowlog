//! Infer and pin an expression (`Arithmetic`/`Factor`).

use flowlog_common::Span;

use crate::Arithmetic;
use crate::ArithmeticOperator;
use crate::BuiltinCall;
use crate::DataType;
use crate::Factor;
use crate::FnCall;
use crate::ParseError;
use crate::VariantExpr;
use crate::VariantPart;
use crate::VariantRead;
use crate::error::grammar_bug;
use crate::pipeline::typecheck::env::UdfSigs;
use crate::pipeline::typecheck::primitive::Bindings;

/// Infers an expression's type, merging factor types left to right.
/// `None` iff every variable factor is unbound (reported later by the
/// range-restriction pass).
pub(super) fn infer_expr(
    expr: &Arithmetic,
    bindings: &Bindings,
    udfs: &UdfSigs,
) -> Result<Option<DataType>, ParseError> {
    let span = expr.span();
    let mut inferred = infer_factor(expr.init(), bindings, udfs)?;

    for (op, factor) in expr.rest() {
        if let Some(kind) = infer_factor(factor, bindings, udfs)? {
            inferred = match inferred {
                None => Some(kind),
                Some(existing) => Some(existing.merge(&kind).ok_or_else(|| {
                    ParseError::ArithmeticTypeMismatch {
                        span,
                        left: existing.defaulted(),
                        right: kind.defaulted(),
                    }
                })?),
            };
        }
        if let Some(kind) = &inferred {
            check_arith_op(kind, op, span)?;
        }
    }
    Ok(inferred)
}

/// Infers a factor's type, as [`infer_expr`] does an expression's.
pub(super) fn infer_factor(
    factor: &Factor,
    bindings: &Bindings,
    udfs: &UdfSigs,
) -> Result<Option<DataType>, ParseError> {
    Ok(match factor {
        Factor::Var(var) => bindings.get(var).map(|(ty, _)| ty.clone()),
        Factor::Const(constant) => Some(constant.ty().clone()),
        Factor::FnCall(call) => Some(infer_fn_call(call, bindings, udfs)?),
        Factor::Builtin(call) => Some(infer_builtin_call(call, bindings, udfs)?),
        // A cast is a runtime no-op, so its operand must already have the
        // target's primitive, or the cast would be silently dropped: a
        // scalar the target's root, a tuple one field by field. A
        // polymorphic literal takes it, a field of a written tuple included,
        // so the cast, not the expression around it, fixes the literal's
        // width.
        Factor::Cast(cast) => match infer_factor(cast.inner(), bindings, udfs)? {
            Some(operand) => {
                let root = cast.target()?.root();
                if !operand.fits(root) {
                    return Err(ParseError::IllegalCast {
                        span: cast.span(),
                        from: operand.to_string(),
                        to: cast.target_type().to_string(),
                    });
                }
                Some(root.clone())
            }
            None => None,
        },
        Factor::Variant(variant) => Some(infer_variant(variant, bindings, udfs)?),
        Factor::VariantRead(read) => Some(infer_variant_read(read, bindings, udfs)?),
        Factor::Group(expr) => infer_expr(expr, bindings, udfs)?,
        // Tuple construct `(e0, ...)`: the type is the fixed tuple of the
        // fields' types. A literal field keeps its literal type, for what
        // the tuple is compared with or flows into to fix its width.
        Factor::Tuple(fields) => {
            let mut types = Vec::with_capacity(fields.len());
            for field in fields {
                match infer_expr(field, bindings, udfs)? {
                    Some(kind) => types.push(kind),
                    // A field is unbound: the range-restriction pass reports
                    // it; we can't determine the tuple type yet.
                    None => return Ok(None),
                }
            }
            Some(DataType::FixedTuple(types))
        }
        // Rule construction leaves a `_` only as an argument of a pattern
        // in an atom, which `infer_variant` passes over.
        Factor::Placeholder => {
            return Err(grammar_bug("`_` was not named by rule construction"));
        }
        // Projection `tuple.index` (synthesized by the destructure desugar):
        // the type is the indexed field's type. A non-tuple base or an
        // out-of-range index means the user destructured something that isn't a
        // tuple of that shape: a clean user error, not an internal bug.
        Factor::TupleProj { tuple, index } => match infer_expr(tuple, bindings, udfs)? {
            Some(DataType::FixedTuple(fields)) => match fields.get(*index) {
                Some(ty) => Some(ty.clone()),
                None => {
                    return Err(ParseError::TupleDestructure {
                        span: tuple.span(),
                        detail: format!(
                            "destructure pattern has more than {} field(s)",
                            fields.len()
                        ),
                    });
                }
            },
            Some(other) => {
                return Err(ParseError::TupleDestructure {
                    span: tuple.span(),
                    detail: format!(
                        "cannot destructure `{}`, which is not a tuple",
                        other.defaulted()
                    ),
                });
            }
            None => None,
        },
        Factor::Aggregate(aggregate) => {
            return Err(grammar_bug(format!(
                "aggregate `{aggregate}` was not hoisted out of its expression"
            )));
        }
    })
}

/// Type-checks a built-in call against its
/// [`BuiltinOperator`](crate::BuiltinOperator) signature. Arity is already
/// enforced by the parser, so only per-arg types here.
fn infer_builtin_call(
    call: &BuiltinCall,
    bindings: &Bindings,
    udfs: &UdfSigs,
) -> Result<DataType, ParseError> {
    let op = call.op();
    debug_assert_eq!(
        call.args().len(),
        op.param_allowed_types().len(),
        "parser should enforce builtin arity"
    );

    // An arg is valid if its type is in the parameter's allowed set. A
    // multi-element set is a polymorphic parameter (e.g. `to_string` over any
    // numeric/bool scalar). A tuple operand fits no scalar set, so it passes
    // only a parameter that accepts tuples (`ord`).
    let typed_args = call
        .args()
        .iter()
        .zip(op.param_allowed_types().iter())
        .enumerate();
    for (i, (arg, allowed)) in typed_args {
        let Some(kind) = infer_expr(arg, bindings, udfs)? else {
            continue;
        };
        let fits =
            allowed.iter().any(|t| kind.fits(t)) || (kind.is_tuple() && op.param_accepts_tuple(i));
        if !fits {
            return Err(ParseError::BuiltinArgType {
                span: arg.span(),
                op,
                arg_index: i,
                expected: allowed.to_vec(),
                found: kind.defaulted(),
            });
        }
    }

    Ok(op.ret_type())
}

fn infer_fn_call(
    call: &FnCall,
    bindings: &Bindings,
    udfs: &UdfSigs,
) -> Result<DataType, ParseError> {
    let (param_types, ret_ty) = udfs
        .get(call.name())
        .ok_or_else(|| ParseError::UndeclaredUdf {
            span: call.span(),
            name: call.name().to_string(),
        })?;

    if call.args().len() != param_types.len() {
        return Err(ParseError::UdfArity {
            span: call.span(),
            name: call.name().to_string(),
            expected: param_types.len(),
            found: call.args().len(),
        });
    }

    let typed_args = call.args().iter().zip(param_types.iter());
    for (arg, (param_name, expected)) in typed_args {
        let Some(kind) = infer_expr(arg, bindings, udfs)? else {
            continue;
        };
        if !kind.fits(expected) {
            return Err(ParseError::UdfArgType {
                span: arg.span(),
                name: call.name().to_string(),
                param: param_name.clone(),
                expected: expected.clone(),
                found: kind.defaulted(),
            });
        }
    }

    Ok(ret_ty.clone())
}

/// Type-checks what a pattern reads of a value: the value is of the
/// pattern's algebraic data type. Whether it is the variant is a boolean,
/// and a field has the type the variant declares for it.
fn infer_variant_read(
    read: &VariantRead,
    bindings: &Bindings,
    udfs: &UdfSigs,
) -> Result<DataType, ParseError> {
    let adt = read.adt().data_type();
    // An unbound variable is reported by the range-restriction pass.
    if let Some(found) = infer_expr(read.value(), bindings, udfs)?
        && !found.fits(&adt)
    {
        return Err(ParseError::VariantPatternType {
            span: read.span(),
            variant: read.name().to_string(),
            expected: adt,
            found: found.defaulted(),
        });
    }
    match read.part() {
        VariantPart::Is => Ok(DataType::Bool),
        VariantPart::Field(index) => read
            .adt()
            .variant(read.name())
            .and_then(|variant| variant.fields().get(index))
            .cloned()
            .ok_or_else(|| grammar_bug(format!("`{read}` reads a field its variant lacks"))),
    }
}

/// Type-checks a variant expression against the fields its variant
/// declares: each argument is of its field's type, and a `_`, which a
/// pattern in an atom holds for a field it does not read, is of any. There
/// are as many arguments as fields in a program whose names resolved. The
/// expression has the variant's algebraic data type.
pub(super) fn infer_variant(
    variant: &VariantExpr,
    bindings: &Bindings,
    udfs: &UdfSigs,
) -> Result<DataType, ParseError> {
    let field_types = variant.field_types()?;
    let typed_args = variant.args().iter().zip(field_types).enumerate();
    for (index, (arg, expected)) in typed_args {
        if arg.is_placeholder() {
            continue;
        }
        // An unbound variable is reported by the range-restriction pass.
        let Some(kind) = infer_expr(arg, bindings, udfs)? else {
            continue;
        };
        if !kind.fits(expected) {
            return Err(ParseError::VariantFieldType {
                span: arg.span(),
                variant: variant.name().to_string(),
                index,
                expected: expected.clone(),
                found: kind.defaulted(),
            });
        }
    }
    Ok(variant.adt()?.data_type())
}

/// Numeric ops (`+`, `-`, `*`, `/`, `%`, `^`) require numeric factors;
/// the bitwise ops require integer factors. String / bool / tuple
/// factors can't appear in arithmetic.
fn check_arith_op(kind: &DataType, op: &ArithmeticOperator, span: Span) -> Result<(), ParseError> {
    let kind = kind.defaulted();
    let allowed = if op.is_bitwise() {
        kind.is_integer()
    } else {
        kind.is_numeric()
    };
    if allowed {
        Ok(())
    } else {
        Err(ParseError::ArithmeticOpNotAllowed {
            span,
            op: op.clone(),
            ty: kind,
        })
    }
}

/// Pins every polymorphic literal in `expr` to `target`. Recurses into UDF
/// argument expressions using the UDF's declared parameter types, which are
/// independent of the enclosing expression's `target`.
pub(super) fn pin_expr(
    expr: &mut Arithmetic,
    target: &DataType,
    bindings: &Bindings,
    udfs: &UdfSigs,
) -> Result<(), ParseError> {
    let span = expr.span();
    for factor in expr.factors_mut() {
        pin_factor(factor, target, span, bindings, udfs)?;
    }
    Ok(())
}

fn pin_factor(
    factor: &mut Factor,
    target: &DataType,
    span: Span,
    bindings: &Bindings,
    udfs: &UdfSigs,
) -> Result<(), ParseError> {
    match factor {
        Factor::Const(constant) => {
            if constant.is_polymorphic() {
                constant.pin(target.clone(), span)?;
            }
            Ok(())
        }
        Factor::Var(_) => Ok(()),
        Factor::FnCall(call) => pin_fn_call(call, bindings, udfs),
        Factor::Builtin(call) => pin_builtin_call(call, bindings, udfs),
        // The cast, not the expression around it, fixes the width of the
        // literals in its operand.
        Factor::Cast(cast) => {
            let root = cast.target()?.root().clone();
            pin_factor(cast.inner_mut(), &root, span, bindings, udfs)
        }
        Factor::Variant(variant) => pin_variant(variant, bindings, udfs),
        Factor::Group(expr) => pin_expr(expr, target, bindings, udfs),
        // Tuple construct: pin each field against its declared field type.
        Factor::Tuple(fields) => {
            if let DataType::FixedTuple(field_types) = target {
                let typed_fields = fields.iter_mut().zip(field_types.iter());
                for (field, field_type) in typed_fields {
                    pin_expr(field, field_type, bindings, udfs)?;
                }
            }
            Ok(())
        }
        Factor::Placeholder => Err(grammar_bug("`_` was not named by rule construction")),
        // The tuple read is pinned to its own type, whichever field is
        // read. A tuple the rule wrote out was taken apart before this
        // pass, so the literals left under a projection are those in the
        // arguments of a UDF that returns the tuple.
        Factor::TupleProj { tuple, .. } => match infer_expr(tuple, bindings, udfs)? {
            Some(tuple_type) => pin_expr(tuple, &tuple_type, bindings, udfs),
            // An unbound variable is reported by the range-restriction pass.
            None => Ok(()),
        },
        // The value read is of the variant's type, whichever part is read.
        Factor::VariantRead(read) => {
            let adt = read.adt().data_type();
            pin_expr(read.value_mut(), &adt, bindings, udfs)
        }
        Factor::Aggregate(aggregate) => Err(grammar_bug(format!(
            "aggregate `{aggregate}` was not hoisted out of its expression"
        ))),
    }
}

/// Pins the literals in each argument of `variant` to the width the
/// variant declares for its field, whatever the enclosing context asks of
/// the whole value. A `_`, which a pattern in an atom holds, has none.
pub(super) fn pin_variant(
    variant: &mut VariantExpr,
    bindings: &Bindings,
    udfs: &UdfSigs,
) -> Result<(), ParseError> {
    let field_types = variant.field_types()?.to_vec();
    let typed_args = variant.args_mut().iter_mut().zip(&field_types);
    for (arg, field_type) in typed_args {
        if !arg.is_placeholder() {
            pin_expr(arg, field_type, bindings, udfs)?;
        }
    }
    Ok(())
}

/// Pins polymorphic literals in a built-in call. Every arg is pinned to its own
/// inferred type: validation already guaranteed the arg fits the parameter's
/// allowed set, so the operand's own type is the right (and only consistent)
/// pin target: for fixed-type params it equals the declared type, and for
/// polymorphic params (`to_string`) it's whatever the operand actually is.
/// An operand the built-in numbers takes no default width
/// ([`pin_numbered`]).
fn pin_builtin_call(
    call: &mut BuiltinCall,
    bindings: &Bindings,
    udfs: &UdfSigs,
) -> Result<(), ParseError> {
    let op = call.op();
    let args = call.args_mut().iter_mut().enumerate();
    for (index, arg) in args {
        if op.param_accepts_tuple(index) {
            pin_numbered(arg, bindings, udfs)?;
        } else if let Some(kind) = infer_expr(arg, bindings, udfs)? {
            pin_expr(arg, &kind.defaulted(), bindings, udfs)?;
        }
    }
    Ok(())
}

/// Pins `operand`, an expression a built-in numbers, to its own type: a
/// written tuple field by field.
///
/// # Errors
///
/// Returns [`ParseError::OrdLiteralWidth`] for a field of literals alone,
/// which has no width of its own.
// A tuple's type holds the width of each field, and the built-in numbers a
// tuple among those of its type. A width picked by default here could
// differ from the one the same tuple takes in a column and number it
// apart, silently, so the program states the width instead. The fields are
// walked so that the error points at the one without a width. A tuple
// under a cast is not: the cast gives each field its width. Nor is a
// projection: substitution leaves a projection only of a variable or of a
// UDF's result, whose fields have their widths, or of a written tuple that
// has no such field or sits under a cast of another shape, and inference
// refuses both of those.
fn pin_numbered(
    operand: &mut Arithmetic,
    bindings: &Bindings,
    udfs: &UdfSigs,
) -> Result<(), ParseError> {
    if operand.rest().is_empty()
        && let Factor::Tuple(fields) = operand.init_mut()
    {
        return fields
            .iter_mut()
            .try_for_each(|field| pin_numbered(field, bindings, udfs));
    }
    match infer_expr(operand, bindings, udfs)? {
        Some(kind) if kind.is_literal() => Err(ParseError::OrdLiteralWidth {
            span: operand.span(),
        }),
        Some(kind) => pin_expr(operand, &kind, bindings, udfs),
        // An unbound variable is reported by the range-restriction pass.
        None => Ok(()),
    }
}

/// Checks `value`, an expression that no place gives a type: the types in
/// it, and each literal of a part that has a width against that width. The
/// parts are the value, or for a written tuple its fields, as one field may
/// have a width and another none. A part without a width is held to none.
///
/// A part has a width when it has one in `asked`, the types before the
/// aggregates took their defaults: what would read `c + 3000000000` could
/// give the count `c` a width that holds the literal. Its literals are
/// checked in `bindings`, the types after, as a call in it reads an
/// aggregate that nothing asked a width of at its default: `ord((c,))`.
pub(super) fn check_own_widths(
    value: &Arithmetic,
    asked: &Bindings,
    bindings: &Bindings,
    udfs: &UdfSigs,
) -> Result<(), ParseError> {
    if value.rest().is_empty()
        && let Factor::Tuple(fields) = value.init()
    {
        return fields
            .iter()
            .try_for_each(|field| check_own_widths(field, asked, bindings, udfs));
    }
    let has_width = infer_expr(value, asked, udfs)?.is_some_and(|kind| !kind.is_literal());
    if !has_width {
        return Ok(());
    }
    match infer_expr(value, bindings, udfs)? {
        // Pinned in a copy, as pinning is what finds a literal out of range.
        Some(width) => pin_expr(&mut value.clone(), &width, bindings, udfs),
        // An unbound variable is reported by the range-restriction pass.
        None => Ok(()),
    }
}

fn pin_fn_call(call: &mut FnCall, bindings: &Bindings, udfs: &UdfSigs) -> Result<(), ParseError> {
    // Collected by value so the recursive `pin_expr` below can reborrow `udfs`;
    // holding `&param_types` from `udfs.get(...)` across the recursion would
    // block it.
    let param_types: Vec<DataType> = udfs
        .get(call.name())
        .map(|(params, _)| params.iter().map(|(_, ty)| ty.clone()).collect())
        .ok_or_else(|| grammar_bug(format!("pin_fn_call: UDF `{}` not declared", call.name())))?;
    let typed_args = call.args_mut().iter_mut().zip(param_types.iter());
    for (arg, param_type) in typed_args {
        pin_expr(arg, param_type, bindings, udfs)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use flowlog_common::Config;
    use flowlog_common::Span;
    use rstest::rstest;

    use super::*;
    use crate::ArithmeticOperator;
    use crate::AtomArg;
    use crate::Constant;
    use crate::DataType;
    use crate::Factor;
    use crate::HeadArg;
    use crate::ParseError;
    use crate::Predicate;
    use crate::assert_err;
    use crate::test_harness::assembled;
    use crate::test_harness::checked;

    /// Arithmetic mixing an integer and a float (`int32 + 5.0`) has no meet
    /// and is rejected.
    #[test]
    fn arithmetic_mixing_int_and_float_rejected() {
        let src = "\
            .decl Score(pts: int32)\n\
            .decl Out(v: int32)\n\
            .input Score(IO=\"file\", filename=\"Score.csv\", delimiter=\",\")\n\
            .output Out\n\
            Out(pts + 5.0) :- Score(pts).\n";
        assert_err!(checked(src), ParseError::ArithmeticTypeMismatch { .. });
    }

    // --- Variant expressions ---

    /// [`val_rule_program`] whose rule derives `head` from
    /// `In(x: int32, s: string)`.
    fn val_program(head: &str) -> String {
        val_rule_program(&format!("{head} :- In(x, s)."))
    }

    /// A program over the type `Val` whose one rule is `rule`.
    fn val_rule_program(rule: &str) -> String {
        format!(
            ".type Val = Top {{}} | Cst {{ v: int64 }} | Pair {{ a: int32, s: string }}\n\
             .type Wrap = W {{ inner: Val }}\n\
             .decl In(x: int32, s: string)\n\
             .decl Out(v: Val)\n\
             .decl Wrapped(w: Wrap)\n\
             .input In(IO=\"file\", filename=\"In.csv\", delimiter=\",\")\n\
             .output Out\n\
             .output Wrapped\n\
             {rule}\n"
        )
    }

    #[rstest]
    #[case::fields_of_its_own("Out($Pair(x + 1, s))")]
    #[case::a_field_of_another_adt("Wrapped($W($Top()))")]
    fn a_variant_expr_of_its_fields_types_checks(#[case] head: &str) {
        checked(&val_program(head)).unwrap();
    }

    /// A literal has no width of its own: the field's declared type gives
    /// it one, whatever the type of the column the value goes to.
    #[test]
    fn a_literal_argument_takes_the_width_its_field_declares() {
        let program = checked(&val_program("Out($Cst(7))")).unwrap();
        let HeadArg::Arith(arith) = &program.rules()[0].head().head_arguments()[0] else {
            panic!("expected an expression as the head's argument");
        };
        let Factor::Variant(variant) = arith.init() else {
            panic!("expected a variant expression, got {arith}");
        };
        assert_eq!(
            variant.args()[0].init(),
            &Factor::Const(Constant::new(DataType::Int64, "7"))
        );
    }

    /// A variable a pattern binds has its field's type: `n` is the
    /// `int64` of `Cst`, which the `int32` field of `Pair` refuses.
    #[test]
    fn a_pattern_binds_a_variable_of_its_fields_type() {
        let rule = |head: &str| val_rule_program(&format!("{head} :- Out($Cst(n))."));
        checked(&rule("Out($Cst(n + 1))")).unwrap();
        assert_err!(
            checked(&rule("Out($Pair(n, \"a\"))")),
            ParseError::VariantFieldType { index: 0, found, .. } if found == &DataType::Int64
        );
    }

    /// A literal argument of a pattern in an atom takes the width of its
    /// field, as one of a variant the rule writes does.
    #[test]
    fn a_literal_in_a_pattern_in_an_atom_takes_the_width_its_field_declares() {
        let source = val_rule_program("Out($Top()) :- Out($Cst(7)).");
        let program = checked(&source).unwrap();
        let atom = program.rules()[0].body_atoms()[0];
        let AtomArg::Pattern(pattern) = &atom.arguments()[0] else {
            panic!("expected a pattern as the argument of {atom}");
        };
        assert_eq!(
            pattern.args()[0].init(),
            &Factor::Const(Constant::new(DataType::Int64, "7"))
        );
    }

    /// A `_` in a pattern in an atom faces a field of any type.
    #[test]
    fn a_placeholder_in_a_pattern_in_an_atom_type_checks() {
        let rule = "Out($Top()) :- Out($Pair(_, _)), Wrapped($W($Cst(_))).";
        checked(&val_rule_program(rule)).unwrap();
    }

    #[test]
    fn a_pattern_over_a_value_of_another_type_is_rejected() {
        let source = val_rule_program("Out($Top()) :- In($Cst(n), _).");
        assert_err!(
            checked(&source),
            ParseError::VariantPatternType { variant, expected, found, .. }
                if variant == "Cst" && expected.to_string() == "Val" && found == &DataType::Int32
        );
    }

    // Cases: head, the field's position, its declared type.
    #[rstest]
    #[case::another_integer_width("Out($Cst(x))", 0, "int64")]
    #[case::the_second_field("Out($Pair(x, x))", 1, "string")]
    #[case::another_adt("Wrapped($W($W($Top())))", 0, "Val")]
    fn an_argument_of_another_type_than_its_field_is_rejected(
        #[case] head: &str,
        #[case] at: usize,
        #[case] declared: &str,
    ) {
        assert_err!(
            checked(&val_program(head)),
            ParseError::VariantFieldType { index, expected, .. }
                if *index == at && expected.to_string() == declared
        );
    }

    /// A call to a function with no `.extern fn` declaration is rejected.
    #[test]
    fn undeclared_udf_call_rejected() {
        let src = "\
            .decl In(x: int32)\n\
            .decl Out(v: int32)\n\
            .input In(IO=\"file\", filename=\"In.csv\", delimiter=\",\")\n\
            .output Out\n\
            Out(f(x)) :- In(x).\n";
        assert_err!(checked(src), ParseError::UndeclaredUdf { .. });
    }

    /// `check_arith_op` rejects every non-numeric type around an
    /// arithmetic op. String concatenation lives in the `cat(a, b)`
    /// built-in (not exercised here; built-ins go through a separate
    /// signature-check path), so a string factor in an arithmetic
    /// expression is always wrong. A regression in any row would
    /// silently flip acceptance for real programs.
    #[test]
    fn check_arith_op_table() {
        use ArithmeticOperator::*;
        use DataType::*;

        let span = Span::DUMMY;

        // Positive: numeric with numeric ops is fine.
        assert!(check_arith_op(&Int32, &Plus, span).is_ok());
        assert!(check_arith_op(&Float64, &Multiply, span).is_ok());
        assert!(check_arith_op(&Float64, &Power, span).is_ok());

        // Positive: bitwise ops on any integer width and signedness.
        assert!(check_arith_op(&Int32, &BitAnd, span).is_ok());
        assert!(check_arith_op(&UInt64, &ShiftRightUnsigned, span).is_ok());
        assert!(check_arith_op(&IntLit, &BitOr, span).is_ok());

        // Negative: bitwise ops need integers; floats are out.
        assert!(check_arith_op(&Float64, &BitAnd, span).is_err());
        assert!(check_arith_op(&Float32, &ShiftLeft, span).is_err());
        assert!(check_arith_op(&FloatLit, &BitXor, span).is_err());

        // Negative: numeric op on strings is an error.
        assert!(check_arith_op(&String, &Plus, span).is_err());
        assert!(check_arith_op(&String, &BitOr, span).is_err());

        // Negative: Bool rejects every arithmetic op.
        assert!(check_arith_op(&Bool, &Plus, span).is_err());
        assert!(check_arith_op(&Bool, &Multiply, span).is_err());
    }

    /// Nested UDF call: in `f(1) + x` where `x: int64` and `f: int8 -> int64`,
    /// the `1` must be pinned to the UDF's parameter width (`Int8`), NOT the
    /// enclosing expression's target (`Int64`). A regression using outer
    /// context inside `pin_fn_call` would silently widen the literal.
    #[test]
    fn nested_udf_arg_pinned_to_param_type_not_outer_target() {
        let src = "\
            .decl Item(x: int64)\n\
            .decl Flag(x: int64)\n\
            .input Item(IO=\"file\", filename=\"Item.csv\", delimiter=\",\")\n\
            .output Flag\n\
            .extern fn f(a: int8) -> int64\n\
            Flag(f(1) + x) :- Item(x).\n";
        let program = checked(src).expect("type-check should succeed");
        let rule = &program.rules()[0];
        let head_arith = match &rule.head().head_arguments()[0] {
            HeadArg::Arith(a) => a,
            other => panic!("expected Arith head arg, got {other:?}"),
        };
        let fc = match head_arith.init() {
            Factor::FnCall(fc) => fc,
            other => panic!("expected FnCall factor, got {other:?}"),
        };
        match fc.args()[0].init() {
            Factor::Const(c) => assert_eq!(
                c,
                &Constant::new(DataType::Int8, "1"),
                "UDF arg must pin to param type (Int8), not outer target (Int64)"
            ),
            other => panic!("expected Const, got {other:?}"),
        }
    }

    /// A literal under a field read out of a UDF's result takes the width
    /// of its parameter, as in any other call: not that of the column the
    /// field goes to, and not a default.
    #[test]
    fn a_literal_in_a_udf_whose_result_is_taken_apart_takes_its_parameters_width() {
        let src = "\
            .type Range = ( lo: int8, hi: int8 )\n\
            .decl Item(x: int8)\n\
            .decl Low(x: int8)\n\
            .input Item(IO=\"file\", filename=\"Item.csv\", delimiter=\",\")\n\
            .output Low\n\
            .extern fn reach(start: int8, len: int64) -> Range\n\
            Low(lo) :- Item(x), r = reach(x, 5), (lo, _) = r.\n";
        let program = checked(src).unwrap();
        let HeadArg::Arith(low) = &program.rules()[0].head().head_arguments()[0] else {
            panic!("expected an expression as the head's argument");
        };
        let Factor::TupleProj { tuple, .. } = low.init() else {
            panic!("expected a field read out of a tuple, got {low}");
        };
        let Factor::FnCall(call) = tuple.init() else {
            panic!("expected a UDF call, got {tuple}");
        };
        assert_eq!(
            call.args()[1].init(),
            &Factor::Const(Constant::new(DataType::Int64, "5"))
        );
    }

    /// Arithmetic on a tuple operand is rejected at type-check (a clean
    /// diagnostic, not a generated-Rust `Add`-not-satisfied error).
    #[test]
    fn tuple_arithmetic_rejected() {
        let src = "\
            .type Pair = ( a: number, b: number )\n\
            .decl In(x: number, y: number)\n\
            .decl Out(q: Pair)\n\
            .input In(IO=\"file\", filename=\"In.csv\", delimiter=\",\")\n\
            .output Out\n\
            Out(q) :- In(x, y), p = (x, y), q = p + p.\n";
        assert!(
            checked(src).is_err(),
            "arithmetic on a tuple operand must be rejected"
        );
    }

    /// Destructuring a non-tuple bound variable is a clean user error, not an
    /// internal compiler panic.
    #[test]
    fn destructure_of_non_tuple_is_clean_error() {
        let src = "\
            .decl In(x: symbol)\n\
            .decl Out(a: symbol)\n\
            .input In(IO=\"file\", filename=\"In.csv\", delimiter=\",\")\n\
            .output Out\n\
            Out(a) :- In(x), x = (a, b).\n";
        match checked(src) {
            Err(ParseError::TupleDestructure { .. }) => {}
            other => panic!("expected a clean TupleDestructure error, got {other:?}"),
        }
    }

    /// A destructure with only placeholders against a non-tuple is rejected
    /// (the placeholder still witnesses tuple-ness/arity), not silently
    /// accepted.
    #[test]
    fn placeholder_only_destructure_of_non_tuple_rejected() {
        let src = "\
            .decl In(x: symbol)\n\
            .decl Out(x: symbol)\n\
            .input In(IO=\"file\", filename=\"In.csv\", delimiter=\",\")\n\
            .output Out\n\
            Out(x) :- In(x), x = (_,).\n";
        assert!(
            checked(src).is_err(),
            "`x = (_,)` on a non-tuple `x` must be rejected"
        );
    }

    /// A trailing placeholder past the tuple's arity is rejected, not ignored.
    #[test]
    fn extra_placeholder_past_arity_rejected() {
        let src = "\
            .type Pair = ( a: symbol, b: symbol )\n\
            .decl In(x: symbol, y: symbol)\n\
            .decl P(p: Pair)\n\
            .decl Out(a: symbol)\n\
            .input In(IO=\"file\", filename=\"In.csv\", delimiter=\",\")\n\
            .output Out\n\
            P(p)   :- In(x, y), p = (x, y).\n\
            Out(a) :- P(p), p = (a, b, _).\n";
        assert!(
            checked(src).is_err(),
            "a trailing `_` past the tuple's arity must be rejected"
        );
    }

    /// A destructure pattern wider than the tuple is a clean error, not a panic.
    #[test]
    fn over_arity_destructure_is_clean_error() {
        let src = "\
            .type Pair = ( a: symbol, b: symbol )\n\
            .decl In(x: symbol, y: symbol)\n\
            .decl P(p: Pair)\n\
            .decl Out(c: symbol)\n\
            .input In(IO=\"file\", filename=\"In.csv\", delimiter=\",\")\n\
            .output Out\n\
            P(p)   :- In(x, y), p = (x, y).\n\
            Out(c) :- P(p), p = (a, b, c).\n";
        match checked(src) {
            Err(ParseError::TupleDestructure { .. }) => {}
            other => panic!("expected a clean TupleDestructure error, got {other:?}"),
        }
    }

    /// Returns a program whose one rule filters an `int32` input by
    /// `comparison`, with `Big`, a subtype of `int64`, declared to cast to.
    fn filtered_by(comparison: &str) -> String {
        format!(
            ".type Big <: int64\n\
             .type One = ( v: int32 )\n\
             .type Byte = ( v: int8 )\n\
             .decl K(x: int32)\n\
             .decl T(p: One)\n\
             .decl O(x: int32)\n\
             .input K(IO=\"file\", filename=\"K.csv\", delimiter=\",\")\n\
             .output O\n\
             O(x) :- K(x), {comparison}.\n\
             T((x,)) :- K(x).\n"
        )
    }

    /// A cast, not its context, fixes a literal operand's width: compared
    /// only with literals, the operand takes the cast's root rather than the
    /// default `int32` or `f32`, a subtype's root included.
    // Cases: comparison, cast literal once pinned.
    #[rstest]
    #[case::int64_above_int32(
        "as(3000000000, int64) > 0",
        Constant::new(DataType::Int64, "3000000000")
    )]
    #[case::float64("as(1.5, f64) > 0.0", Constant::new(DataType::Float64, "1.5"))]
    #[case::subtype(
        "as(3000000000, Big) > 0",
        Constant::new(DataType::Int64, "3000000000")
    )]
    fn cast_literal_pinned_to_target_primitive(
        #[case] comparison: &str,
        #[case] literal: Constant,
    ) {
        let program = checked(&filtered_by(comparison)).unwrap();
        let cmp = match &program.rules()[0].rhs()[1] {
            Predicate::Compare(c) => c,
            other => panic!("expected comparison, got {other:?}"),
        };
        assert_eq!(cmp.left().init(), &Factor::Const(literal));
    }

    /// `as()` is a runtime no-op, not a conversion, so an operand of another
    /// primitive root is rejected, a tuple with such a field included. The
    /// error names a literal's family and any other operand's type, a
    /// count's once a use fixed it.
    // Cases: comparison, from, to.
    #[rstest]
    #[case::literal("as(1, f64) > 0.5", "integer literal", "f64")]
    #[case::atom_bound_variable("as(x, int64) > 0", "int32", "int64")]
    #[case::grouped_expression("as((x + 1), int64) > 0", "int32", "int64")]
    #[case::count_fixed_by_a_comparison(
        "c = count : K(y), c < x, as(c, int64) > 0",
        "int32",
        "int64"
    )]
    #[case::tuple_field("as((x,), Byte) != (1,)", "(int32)", "Byte")]
    #[case::tuple_literal_field("as((1.5,), Byte) != (1,)", "(float literal)", "Byte")]
    #[case::tuple_variable("T(p), as(p, Byte) != (1,)", "(int32)", "Byte")]
    fn cast_across_primitive_roots_rejected(
        #[case] comparison: &str,
        #[case] expected_from: &str,
        #[case] expected_to: &str,
    ) {
        assert_err!(
            checked(&filtered_by(comparison)),
            ParseError::IllegalCast { from, to, .. }
                if from == expected_from && to == expected_to
        );
    }

    /// A cast over a written tuple fixes the width of a literal field, as a
    /// cast of the literal would: compared only with literals, `300` is held
    /// to the `int8` its field declares rather than the default `int32`.
    #[test]
    fn tuple_cast_fixes_the_width_of_a_literal_field() {
        assert_err!(
            checked(&filtered_by("as((300,), Byte) != (1,)")),
            ParseError::LiteralOutOfRange {
                target: DataType::Int8,
                ..
            }
        );
    }

    /// A tuple under a cast has the type the cast names, and what it is
    /// compared with gives its literal field no other width.
    #[test]
    fn tuple_cast_is_not_sized_by_the_other_side() {
        assert_err!(
            checked(&filtered_by("as((3,), Byte) != (x,)")),
            ParseError::ComparisonTypeMismatch { left, right, .. }
                if *left == DataType::FixedTuple(vec![DataType::Int8])
                    && *right == DataType::FixedTuple(vec![DataType::Int32])
        );
    }

    /// A cast over a tuple names a tuple type as wide; any other target is
    /// illegal, also when the rule takes the tuple apart and reads a field
    /// the target does have, or under `ord`, where the field's literal
    /// would otherwise reach code generation without a width.
    #[rstest]
    #[case::a_scalar_target("Out(a) :- In(x), p = as((x,), int32), p = (a,).")]
    #[case::a_wider_target("Out(a) :- In(x), p = as((x,), Two), p = (a,).")]
    #[case::a_narrower_target("Out(a) :- In(x), p = as((x, x), One), p = (a, b).")]
    #[case::a_chain_growing("Out(a) :- In(x), p = as(as((x,), One), Two), p = (a,).")]
    #[case::a_chain_shrinking("Out(a) :- In(x), p = as(as((x, x), Two), One), p = (a, b).")]
    #[case::a_literal_under_ord("Out(ord((a,))) :- In(x), p = as((1,), int32), p = (a,).")]
    #[case::not_taken_apart("Out(x) :- In(x), as((x,), Two) = as((x,), Two).")]
    fn tuple_cast_to_another_shape_rejected(#[case] rule: &str) {
        let src = format!(
            ".type One = ( v: int32 )\n\
             .type Two = ( v: int32, w: int32 )\n\
             .decl In(x: int32)\n\
             .decl Out(x: int32)\n\
             .input In(IO=\"file\", filename=\"In.csv\", delimiter=\",\")\n\
             .output Out\n\
             {rule}\n"
        );
        let mut config = Config {
            str_intern: true,
            ..Config::default()
        };
        let mut program = assembled(&src).expect("assembles");
        assert_err!(
            crate::check_program(&mut program, &mut config),
            ParseError::IllegalCast { .. }
        );
    }

    /// A non-literal operand within the target's primitive root is legal.
    #[test]
    fn cast_within_primitive_root_accepted() {
        checked(&filtered_by("as((x + 1), int32) > 0"))
            .expect("a cast within one primitive root must type");
    }
}
