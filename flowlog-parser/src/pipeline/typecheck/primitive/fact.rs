//! Check and pin declared fact tuples against their `.decl`.

use std::collections::HashMap;

use crate::InlineFact;
use crate::ParseError;
use crate::error::grammar_bug;
use crate::pipeline::typecheck::env::PrimitiveEnv;
use crate::pipeline::typecheck::primitive::Bindings;
use crate::pipeline::typecheck::primitive::expr::infer_variant;
use crate::pipeline::typecheck::primitive::expr::pin_variant;

/// Checks each declared fact tuple's column families against its `.decl`
/// and pins polymorphic literals. Diagnostics cite the fact's head span,
/// except one about an argument of a variant, which cites that argument.
pub(super) fn check_and_pin_facts(
    facts: &mut HashMap<String, Vec<InlineFact>>,
    env: &PrimitiveEnv,
) -> Result<(), ParseError> {
    let no_vars = Bindings::new();
    for (rel_name, entries) in facts.iter_mut() {
        let Some(col_types) = env.decls.get(rel_name) else {
            return Err(grammar_bug(format!(
                "fact references undeclared relation `{rel_name}`"
            )));
        };
        for fact in entries.iter_mut() {
            if fact.columns.len() != col_types.len() {
                return Err(ParseError::HeadArity {
                    span: fact.span,
                    rel: fact.raw_name.clone(),
                    expected: col_types.len(),
                    found: fact.columns.len(),
                });
            }
            let typed_columns = fact.columns.iter_mut().zip(col_types.iter());
            for (value, col_ty) in typed_columns {
                let mismatch = |literal: String| ParseError::LiteralColumnMismatch {
                    span: fact.span,
                    literal,
                    expected: col_ty.clone(),
                };
                // A variant is checked as one in a rule is, each argument
                // against its field, with no variable bound.
                if let Some(variant) = value.as_variant_mut() {
                    let found = infer_variant(variant, &no_vars, &env.udfs)?;
                    if !found.fits(col_ty) {
                        return Err(mismatch(variant.to_string()));
                    }
                    pin_variant(variant, &no_vars, &env.udfs)?;
                    continue;
                }
                let Some(constant) = value.as_const_mut() else {
                    return Err(grammar_bug(format!(
                        "fact `{}` holds `{value}`, which is no value",
                        fact.raw_name
                    )));
                };
                if !constant.ty().fits(col_ty) {
                    return Err(mismatch(constant.to_string()));
                }
                if constant.is_polymorphic() {
                    constant.pin(col_ty.clone(), fact.span)?;
                }
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use crate::Constant;
    use crate::DataType;
    use crate::ParseError;
    use crate::assert_err;
    use crate::test_harness::checked;

    /// Fact tuple literal: `P(5)` with `.decl P(x: uint64)` must pin via
    /// `check_and_pin_facts`. A separate path from rule-body pinning; a
    /// regression here would leak polymorphic literals into `program.facts()`
    /// even when every rule literal is concrete.
    #[test]
    fn fact_tuple_const_pinned_to_declared_column_width() {
        let src = "\
            .decl P(x: uint64)\n\
            .decl Out(x: uint64)\n\
            .output Out\n\
            P(5).\n\
            Out(x) :- P(x).\n";
        let program = checked(src).expect("type-check should succeed");
        let p_facts = program.facts().get("p").expect("p facts");
        let pinned = Constant::new(DataType::UInt64, "5");
        assert_eq!(p_facts[0].columns[0].as_const(), Some(&pinned));
    }

    const DECLS: &str = "\
        .type Wide = Of { n: uint64 }\n\
        .type Other = Not { n: uint64 }\n\
        .decl P(w: Wide)\n\
        .output P\n";

    /// The column gives a literal its width in a fact of constants; in a
    /// variant, the field does.
    #[test]
    fn a_literal_in_a_variant_is_pinned_to_the_width_of_its_field() {
        let program = checked(&format!("{DECLS}P($Of(5)).")).unwrap();
        let value = program.facts()["p"][0].columns[0].as_variant().unwrap();
        let pinned = Constant::new(DataType::UInt64, "5");
        assert_eq!(value.args()[0].as_const(), Some(&pinned));
    }

    #[test]
    fn a_variant_given_another_type_than_its_field_is_rejected() {
        assert_err!(
            checked(&format!("{DECLS}P($Of(\"five\")).")),
            ParseError::VariantFieldType { variant, index: 0, .. } if variant == "Of"
        );
    }

    #[test]
    fn a_variant_of_another_type_than_its_column_is_rejected() {
        assert_err!(
            checked(&format!("{DECLS}P($Not(5)).")),
            ParseError::LiteralColumnMismatch { literal, .. } if literal == "$Not(5)"
        );
    }
}
