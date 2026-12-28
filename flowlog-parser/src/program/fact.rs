//! Inline ground facts (`rel(v1, ...).`).
//!
//! An [`InlineFact`] is one ground tuple written directly in source. Its
//! columns seed the relation's initial contents, and it carries the source
//! span and the user's spelling so diagnostics can refer back to the fact as
//! written.

use flowlog_common::Span;

use crate::Arithmetic;
use crate::HeadArg;
use crate::VariantExpr;
use crate::ast::FlowLogRule;
use crate::error::ParseError;

/// One inline ground fact (`rel(v1, ...).`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InlineFact {
    /// Head span of the source `rel(v1, ...).` fact.
    pub span: Span,
    /// The relation name as spelled at this fact site.
    pub raw_name: String,
    /// The value of each column as written: a constant, or a variant of an
    /// algebraic data type whose arguments are such values.
    pub columns: Vec<Arithmetic>,
}

impl InlineFact {
    /// The `(canonical name, InlineFact)` a fact-shaped rule denotes.
    ///
    /// Returns [`ParseError::GroundRuleNotConst`] if a head argument is not
    /// a value: an unbound variable (`k(E).`), an aggregate, or an
    /// expression with an operator or a call, alone or as an argument of a
    /// variant.
    pub(crate) fn from_rule(rule: &FlowLogRule) -> Result<(String, Self), ParseError> {
        let head = rule.head();
        let mut columns = Vec::with_capacity(head.arity());
        for arg in head.head_arguments() {
            match arg {
                HeadArg::Arith(value) if is_value(value) => columns.push(value.clone()),
                HeadArg::Arith(_) | HeadArg::Var(_) => {
                    return Err(ParseError::GroundRuleNotConst { span: head.span() });
                }
            }
        }
        Ok((
            head.name().to_string(),
            Self {
                span: head.span(),
                raw_name: head.raw_name().to_string(),
                columns,
            },
        ))
    }
}

/// Returns `true` if `expr` is a constant, or a variant whose arguments
/// are constants and such variants.
fn is_value(expr: &Arithmetic) -> bool {
    let args_are_values = |variant: &VariantExpr| variant.args().iter().all(is_value);
    expr.is_const() || expr.as_variant().is_some_and(args_are_values)
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use crate::ParseError;
    use crate::assert_err;
    use crate::test_harness::assembled;

    const DECLS: &str = "\
        .type List = Nil {} | Cons { head: number, tail: List }\n\
        .decl R(l: List, n: number)\n\
        .output R\n";

    // Cases: fact, its columns as written.
    #[rstest]
    #[case::constants("R($Nil(), 1).", &["$Nil()", "1"])]
    #[case::a_variant_with_fields("R($Cons(1, $Nil()), 2).", &["$Cons(1, $Nil())", "2"])]
    #[case::a_variant_in_a_variant(
        "R($Cons(1, $Cons(2, $Nil())), 3).",
        &["$Cons(1, $Cons(2, $Nil()))", "3"]
    )]
    fn a_fact_holds_each_value_as_written(#[case] fact: &str, #[case] columns: &[&str]) {
        let program = assembled(&format!("{DECLS}{fact}")).unwrap();
        let fact = &program.facts()["r"][0];
        let written: Vec<String> = fact.columns.iter().map(ToString::to_string).collect();
        assert_eq!(written, columns);
    }

    // Cases: fact.
    #[rstest]
    #[case::a_variable("R($Nil(), x).")]
    #[case::an_expression("R($Nil(), 1 + 2).")]
    #[case::an_aggregate("R($Nil(), count : { R(_, _) }).")]
    #[case::a_variable_in_a_variant("R($Cons(x, $Nil()), 1).")]
    #[case::an_expression_in_a_variant("R($Cons(1 + 2, $Nil()), 1).")]
    #[case::an_aggregate_in_a_variant("R($Cons(count : { R(_, _) }, $Nil()), 1).")]
    fn a_fact_argument_that_is_no_value_is_rejected(#[case] fact: &str) {
        assert_err!(
            assembled(&format!("{DECLS}{fact}")),
            ParseError::GroundRuleNotConst { .. }
        );
    }
}
