//! Patterns in positive atoms, resolved to what a match reads of the
//! atom's columns.
//!
//! `A(x, $Pair(n, 3))` keeps the rows where column 1 is a `Pair` whose
//! field 1 is `3`, and then holds two variables: `x`, column 0, and `n`,
//! field 0 of that `Pair`.

use std::collections::BTreeMap;
use std::sync::Arc;

use flowlog_parser::Atom;
use flowlog_parser::AtomArg;
use flowlog_parser::ComparisonOperator;
use flowlog_parser::Constant;
use flowlog_parser::DataType;
use flowlog_parser::Variable;
use flowlog_parser::VariantExpr;
use flowlog_parser::VariantPart;

use crate::catalog::ArithmeticPos;
use crate::catalog::AtomArgumentSignature;
use crate::catalog::CatalogError;
use crate::catalog::ComparisonExprPos;
use crate::catalog::FactorPos;

// =============================================================================
// PatternMatch
// =============================================================================

/// What an atom with patterns reads of each row.
#[derive(Debug, Default)]
pub(crate) struct PatternMatch {
    /// The filters that keep the rows every pattern matches, in the order
    /// to apply them: that a value is a variant comes before any read of
    /// that variant's fields.
    pub(crate) filters: Vec<ComparisonExprPos>,
    /// The arguments of the atom that holds the matches: the original's
    /// but its patterns, then each variable only a pattern names.
    pub(crate) arguments: Vec<AtomArg>,
    /// The value of each of `arguments`, in the same order.
    pub(crate) values: Vec<ArithmeticPos>,
}

impl PatternMatch {
    /// Resolves the patterns of the positive atom `atom` against its
    /// columns, `signatures`.
    ///
    /// # Errors
    ///
    /// Returns an internal error if a pattern has no type or an argument
    /// other than a variable, a constant, a `_` or a further pattern, which
    /// rule construction and assembly rule out.
    pub(crate) fn try_new(
        atom: &Atom,
        signatures: &[AtomArgumentSignature],
    ) -> Result<Self, CatalogError> {
        let mut matched = Self::default();
        let mut named: BTreeMap<Variable, ArithmeticPos> = BTreeMap::new();
        let mut patterns: Vec<(&VariantExpr, AtomArgumentSignature)> = Vec::new();
        let columns = atom.arguments().iter().zip(signatures);
        for (argument, &signature) in columns {
            let value = ArithmeticPos::from_var_signature(signature);
            match argument {
                AtomArg::Pattern(pattern) => {
                    patterns.push((pattern, signature));
                    continue;
                }
                AtomArg::Var(variable) => {
                    named
                        .entry(variable.clone())
                        .or_insert_with(|| value.clone());
                }
                AtomArg::Const(_) | AtomArg::Placeholder => {}
            }
            matched.arguments.push(argument.clone());
            matched.values.push(value);
        }
        // After every column: a variable that is also an argument of the
        // atom keeps its column, and the field is compared with it.
        for (pattern, signature) in patterns {
            let value = ArithmeticPos::from_var_signature(signature);
            matched.add_pattern(pattern, &value, &mut named)?;
        }
        Ok(matched)
    }

    /// Adds what matching `value` against `pattern` filters by and reads.
    /// `named` holds the value of each variable the atom named so far: one
    /// named again filters by the two values being equal.
    fn add_pattern(
        &mut self,
        pattern: &VariantExpr,
        value: &ArithmeticPos,
        named: &mut BTreeMap<Variable, ArithmeticPos>,
    ) -> Result<(), CatalogError> {
        let adt = pattern.adt().map_err(|unresolved| {
            CatalogError::internal(format!(
                "pattern `{pattern}` reached planning without its type: {unresolved}"
            ))
        })?;
        let read = |part| {
            let factor = FactorPos::VariantRead {
                value: Box::new(value.clone()),
                adt: Arc::clone(adt),
                name: pattern.name().to_string(),
                part,
            };
            ArithmeticPos::new(factor, Vec::new())
        };
        let literal = |constant| ArithmeticPos::new(FactorPos::Const(constant), Vec::new());

        self.filter_equal(
            read(VariantPart::Is),
            literal(Constant::new(DataType::Bool, "True")),
        );
        let arguments = pattern.args().iter().enumerate();
        for (index, argument) in arguments {
            if argument.is_placeholder() {
                continue;
            }
            let field = read(VariantPart::Field(index));
            if let Some(inner) = argument.as_variant() {
                self.add_pattern(inner, &field, named)?;
            } else if let Some(variable) = argument.as_var() {
                if let Some(earlier) = named.get(variable) {
                    self.filter_equal(field, earlier.clone());
                } else {
                    named.insert(variable.clone(), field.clone());
                    self.arguments.push(AtomArg::Var(variable.clone()));
                    self.values.push(field);
                }
            } else if let Some(written) = argument.as_const() {
                self.filter_equal(field, literal(written.clone()));
            } else {
                return Err(CatalogError::internal(format!(
                    "argument `{argument}` of pattern `{pattern}` reached planning; rule \
                     construction takes every computed value out of an atom"
                )));
            }
        }
        Ok(())
    }

    fn filter_equal(&mut self, left: ArithmeticPos, right: ArithmeticPos) {
        self.filters.push(ComparisonExprPos::from_parts(
            left,
            ComparisonOperator::Equal,
            right,
        ));
    }
}

// =============================================================================
// Tests
// =============================================================================

#[cfg(test)]
mod tests {
    use flowlog_parser::test_harness;
    use rstest::rstest;

    use super::*;
    use crate::catalog::AtomSignature;
    use crate::test_harness::shown;

    /// The match of the first atom of `rule`, over `Val` and `Wrap`.
    fn match_of_first_atom(rule: &str) -> PatternMatch {
        let source = format!(
            ".type Val = Top {{}} | Cst {{ v: int32 }} | Pair {{ a: int32, b: int32 }}\n\
             .type Wrap = W {{ inner: Val }}\n\
             .decl N(x: int32)\n.input N\n\
             .decl A(x: int32, v: Val)\n\
             .decl B(w: Wrap)\n\
             .decl R(x: int32)\n.output R\n\
             {rule}\n\
             A(x, $Cst(x)) :- N(x).\n\
             B($W($Cst(x))) :- N(x).\n"
        );
        let rule = test_harness::rule(&source);
        let atom = rule.body_atoms()[0];
        let signatures: Vec<AtomArgumentSignature> = (0..atom.arity())
            .map(|id| AtomArgumentSignature::new(AtomSignature::new(true, 0), id))
            .collect();
        PatternMatch::try_new(atom, &signatures).expect("a well-formed pattern")
    }

    /// A pattern filters by the variant, then each field in order: a constant
    /// and a variable named before are equal to theirs, and a variable the
    /// pattern is first to name becomes an argument. A `_` reads nothing.
    // Cases: rule, the filters, the arguments, their values.
    #[rstest]
    #[case::a_variable(
        "R(n) :- A(x, $Cst(n)), x > n.",
        &["[(0.1) is $Cst = True]"], &["x", "n"], &["0.0", "(0.1).$Cst.0"]
    )]
    #[case::a_placeholder(
        "R(x) :- A(x, $Pair(_, _)).",
        &["[(0.1) is $Pair = True]"], &["x"], &["0.0"]
    )]
    #[case::a_constant(
        "R(x) :- A(x, $Cst(3)).",
        &["[(0.1) is $Cst = True]", "[(0.1).$Cst.0 = 3]"], &["x"], &["0.0"]
    )]
    #[case::a_variable_of_the_atom(
        "R(x) :- A(x, $Cst(x)).",
        &["[(0.1) is $Cst = True]", "[(0.1).$Cst.0 = 0.0]"], &["x"], &["0.0"]
    )]
    #[case::a_variable_twice_in_the_pattern(
        "R(n) :- A(_, $Pair(n, n)).",
        &["[(0.1) is $Pair = True]", "[(0.1).$Pair.1 = (0.1).$Pair.0]"],
        &["_", "n"], &["0.0", "(0.1).$Pair.0"]
    )]
    #[case::a_pattern_in_the_pattern(
        "R(n) :- B($W($Cst(n))).",
        &["[(0.0) is $W = True]", "[((0.0).$W.0) is $Cst = True]"],
        &["n"], &["((0.0).$W.0).$Cst.0"]
    )]
    fn a_pattern_resolves_to_its_filters_and_the_fields_it_names(
        #[case] rule: &str,
        #[case] filters: &[&str],
        #[case] arguments: &[&str],
        #[case] values: &[&str],
    ) {
        let matched = match_of_first_atom(rule);
        assert_eq!(shown(&matched.filters), filters);
        assert_eq!(shown(&matched.arguments), arguments);
        assert_eq!(shown(&matched.values), values);
    }
}
