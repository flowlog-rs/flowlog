//! Resolves relation names against the declarations: rejects a name
//! declared twice, a malformed semilattice column, one whose semilattice is
//! undeclared or merges another type, or one beside a choice domain,
//! attaches each directive to the relation it names, and rejects a rule,
//! fact, or directive naming an undeclared relation. Also resolves each
//! `as()` target type name and each variant constant against the type
//! registry, and replaces the `.` in an instance-qualified relation name.

use std::collections::HashMap;
use std::collections::HashSet;

use flowlog_common::Span;

use crate::Arithmetic;
use crate::AtomArg;
use crate::Factor;
use crate::HeadArg;
use crate::Predicate;
use crate::Semilattice;
use crate::TypeId;
use crate::TypeRegistry;
use crate::VariantExpr;
use crate::ast::CastTarget;
use crate::ast::FlowLogRule;
use crate::declaration::ExternSemilattice;
use crate::declaration::InputDirective;
use crate::declaration::OutputDirective;
use crate::declaration::PrintSizeDirective;
use crate::declaration::Relation;
use crate::error::DirectiveKind;
use crate::error::ParseError;

/// Rejects duplicate names across top-level and component declarations, a
/// malformed semilattice column, one that does not agree with `semilattices`,
/// the program's, and one beside a choice domain.
pub(super) fn check_declarations(
    relations: &[Relation],
    semilattices: &[ExternSemilattice],
) -> Result<(), ParseError> {
    let mut spans = HashMap::new();
    for relation in relations {
        if let Some(prior) = spans.insert(relation.name(), relation.span()) {
            return Err(ParseError::DuplicateDecl {
                span: relation.span(),
                prior,
                name: relation.raw_name().to_string(),
            });
        }
        check_semilattice(relation, semilattices)?;
        check_choice(relation)?;
    }
    Ok(())
}

/// Rejects a relation with more than one semilattice column, with one that
/// names a semilattice missing from `declared`, or with one whose type its
/// semilattice does not admit: `min` and `max` by their own rule, one of
/// `declared` only the type it is declared to merge.
fn check_semilattice(
    relation: &Relation,
    declared: &[ExternSemilattice],
) -> Result<(), ParseError> {
    let mut semilattices = relation
        .attributes()
        .iter()
        .filter_map(|attr| attr.semilattice().map(|semilattice| (attr, semilattice)));
    let Some((first, semilattice)) = semilattices.next() else {
        return Ok(());
    };
    if semilattices.next().is_some() {
        return Err(ParseError::MultipleSemilatticeColumns {
            span: relation.span(),
            relation: relation.raw_name().to_string(),
        });
    }
    let ty = first.data_type();
    if !semilattice.admits(ty) {
        return Err(ParseError::SemilatticeColumnType {
            span: relation.span(),
            relation: relation.raw_name().to_string(),
            column: first.name().to_string(),
            semilattice: semilattice.clone(),
            ty: ty.clone(),
        });
    }
    match semilattice {
        Semilattice::Min | Semilattice::Max => Ok(()),
        Semilattice::Extern(name) => {
            let Some(declaration) = declared
                .iter()
                .find(|declaration| declaration.name() == name)
            else {
                return Err(ParseError::UndeclaredSemilattice {
                    span: relation.span(),
                    relation: relation.raw_name().to_string(),
                    column: first.name().to_string(),
                    name: name.clone(),
                });
            };
            // Compared as a rule compares the types of two columns, by
            // which declared type each is: the function would run on any
            // type stored the same way, a sibling subtype's included.
            if declaration.type_id() != first.type_id() {
                return Err(ParseError::SemilatticeTypeMismatch {
                    span: relation.span(),
                    declared: declaration.span(),
                    relation: relation.raw_name().to_string(),
                    column: first.name().to_string(),
                    ty: first.type_name().to_string(),
                    merged: declaration.type_name().to_string(),
                });
            }
            Ok(())
        }
    }
}

/// Rejects a relation with both a semilattice column and a choice domain: each
/// merges the relation's rows, and neither order of the two merges is the
/// evident one.
fn check_choice(relation: &Relation) -> Result<(), ParseError> {
    if relation.choice_domain().is_some() && relation.semilattice().is_some() {
        return Err(ParseError::SemilatticeWithChoiceDomain {
            span: relation.span(),
            relation: relation.raw_name().to_string(),
        });
    }
    Ok(())
}

/// Applies `.input`, `.output`, and `.printsize` directives to `relations`.
///
/// Errors if a directive names a relation with no corresponding `.decl`, or if
/// two directives of the same kind name the same relation: the later one in
/// the source is reported against the earlier.
pub(super) fn apply_directives(
    relations: &mut [Relation],
    mut input_directives: Vec<InputDirective>,
    mut output_directives: Vec<OutputDirective>,
    mut printsize_directives: Vec<PrintSizeDirective>,
) -> Result<(), ParseError> {
    input_directives.sort_by_key(|d| d.span().start());
    output_directives.sort_by_key(|d| d.span().start());
    printsize_directives.sort_by_key(|d| d.span().start());

    check_duplicate_directives(
        &input_directives,
        DirectiveKind::Input,
        |d| d.relation_name(),
        |d| d.span(),
    )?;
    check_duplicate_directives(
        &output_directives,
        DirectiveKind::Output,
        |d| d.relation_name(),
        |d| d.span(),
    )?;
    check_duplicate_directives(
        &printsize_directives,
        DirectiveKind::PrintSize,
        |d| d.relation_name(),
        |d| d.span(),
    )?;

    for d in input_directives {
        match relations.iter_mut().find(|r| r.name() == d.relation_name()) {
            Some(rel) => {
                // Tuples are constructed by rules, never read from EDB
                // facts: reject `.input` on a tuple-column relation here
                // rather than panicking the fact-reader codegen later.
                if rel.data_type().iter().any(|dt| dt.is_tuple()) {
                    return Err(ParseError::TupleInInput {
                        span: d.span(),
                        name: rel.raw_name().to_string(),
                    });
                }
                rel.set_input(d.parameters(), d.span())?;
            }
            None => {
                return Err(ParseError::UndeclaredInDirective {
                    span: d.span(),
                    kind: DirectiveKind::Input,
                    name: d.relation_name().to_string(),
                });
            }
        }
    }
    for d in output_directives {
        match relations.iter_mut().find(|r| r.name() == d.relation_name()) {
            Some(rel) => rel.set_output(d.parameters(), d.span())?,
            None => {
                return Err(ParseError::UndeclaredInDirective {
                    span: d.span(),
                    kind: DirectiveKind::Output,
                    name: d.relation_name().to_string(),
                });
            }
        }
    }
    for d in printsize_directives {
        match relations.iter_mut().find(|r| r.name() == d.relation_name()) {
            Some(rel) => rel.set_printsize(true),
            None => {
                return Err(ParseError::UndeclaredInDirective {
                    span: d.span(),
                    kind: DirectiveKind::PrintSize,
                    name: d.relation_name().to_string(),
                });
            }
        }
    }
    Ok(())
}

/// Rejects a relation name repeated within one directive kind, reporting the
/// later occurrence against the first.
fn check_duplicate_directives<T>(
    dirs: &[T],
    kind: DirectiveKind,
    name_of: impl Fn(&T) -> &str,
    get_span: impl Fn(&T) -> Span,
) -> Result<(), ParseError> {
    let mut seen: HashMap<&str, Span> = HashMap::new();
    for d in dirs {
        let name = name_of(d);
        let span = get_span(d);
        if let Some(prior) = seen.get(name) {
            return Err(ParseError::DuplicateDirective {
                span,
                prior: *prior,
                kind,
                name: name.to_string(),
            });
        }
        seen.insert(name, span);
    }
    Ok(())
}

/// Rejects any rule head, body atom, or ground fact whose relation
/// name has no matching `.decl`. Mirrors the check directives already
/// do via [`ParseError::UndeclaredInDirective`]; covering the rule and
/// fact paths here lets later stages assume every reference is
/// declared.
pub(super) fn check_references(
    relations: &[Relation],
    rules: &[FlowLogRule],
    raw_facts: &[FlowLogRule],
) -> Result<(), ParseError> {
    let declared: HashSet<&str> = relations.iter().map(|r| r.name()).collect();

    for rule in rules {
        let head = rule.head();
        if !declared.contains(head.name()) {
            return Err(ParseError::UndeclaredInRule {
                span: head.span(),
                name: head.raw_name().to_string(),
            });
        }
        for atom in rule.body_atoms() {
            if !declared.contains(atom.name()) {
                return Err(ParseError::UndeclaredInRule {
                    span: atom.span(),
                    name: atom.raw_name().to_string(),
                });
            }
        }
    }

    // Validate raw facts before folding them into the map keyed by canonical
    // name: their heads still carry the user's spelling for diagnostics.
    for fact in raw_facts {
        let head = fact.head();
        if !declared.contains(head.name()) {
            return Err(ParseError::UndeclaredInFact {
                span: head.span(),
                name: head.raw_name().to_string(),
            });
        }
    }

    Ok(())
}

/// Resolves the names that `rules` and `facts` take from the type
/// registry: each `as()` target type, and each variant constant's
/// algebraic data type.
///
/// Errors with [`ParseError::UnknownCastType`] or
/// [`ParseError::UnknownVariant`] for a name the registry does not hold.
pub(super) fn resolve_type_names(
    rules: &mut [FlowLogRule],
    facts: &mut [FlowLogRule],
    registry: &TypeRegistry,
) -> Result<(), ParseError> {
    let clauses = rules.iter_mut().chain(facts);
    for rule in clauses {
        resolve_predicate_names(rule.rhs_mut(), registry)?;
        for arg in rule.head_mut().head_arguments_mut() {
            match arg {
                HeadArg::Var(_) => {}
                HeadArg::Arith(a) => resolve_arith_names(a, registry)?,
            }
        }
    }
    Ok(())
}

fn resolve_predicate_names(
    predicates: &mut [Predicate],
    registry: &TypeRegistry,
) -> Result<(), ParseError> {
    for predicate in predicates {
        match predicate {
            Predicate::PositiveAtom(atom) | Predicate::NegativeAtom(atom) => {
                let span = atom.span();
                for arg in atom.arguments_mut() {
                    match arg {
                        AtomArg::Const(constant) => constant.resolve_variant(registry, span)?,
                        AtomArg::Pattern(pattern) => resolve_variant_names(pattern, registry)?,
                        AtomArg::Var(_) | AtomArg::Placeholder => {}
                    }
                }
            }
            Predicate::Compare(cmp) => {
                resolve_arith_names(cmp.left_mut(), registry)?;
                resolve_arith_names(cmp.right_mut(), registry)?;
            }
            Predicate::Aggregate(aggregate) => {
                if let Some(target) = aggregate.target_mut() {
                    resolve_arith_names(target, registry)?;
                }
                resolve_predicate_names(aggregate.body_mut(), registry)?;
            }
        }
    }
    Ok(())
}

fn resolve_arith_names(a: &mut Arithmetic, registry: &TypeRegistry) -> Result<(), ParseError> {
    let span = a.span();
    for f in a.factors_mut() {
        resolve_factor_names(f, span, registry)?;
    }
    Ok(())
}

/// Resolves the type `id` as a cast's target, with the target of each
/// field when it is a tuple type.
fn cast_target(id: TypeId, registry: &TypeRegistry) -> CastTarget {
    let fields = registry
        .tuple_field_ids(id)
        .unwrap_or_default()
        .iter()
        .map(|&field| cast_target(field, registry))
        .collect();
    CastTarget::new(
        id,
        registry.name_of(id).to_string(),
        registry.root_primitive(id),
        fields,
    )
}

/// Resolves the names in `f`, a factor of the expression at `span`.
fn resolve_factor_names(
    f: &mut Factor,
    span: Span,
    registry: &TypeRegistry,
) -> Result<(), ParseError> {
    match f {
        // Rule construction hoisted every aggregate into a binding. A
        // placeholder it left is an argument of a pattern in an atom.
        Factor::Var(_) | Factor::Placeholder | Factor::Aggregate(_) => Ok(()),
        Factor::Const(constant) => constant.resolve_variant(registry, span),
        Factor::FnCall(fc) => fc
            .args_mut()
            .iter_mut()
            .try_for_each(|a| resolve_arith_names(a, registry)),
        Factor::Builtin(bc) => bc
            .args_mut()
            .iter_mut()
            .try_for_each(|a| resolve_arith_names(a, registry)),
        Factor::Cast(c) => {
            let id =
                registry
                    .lookup(c.target_type())
                    .ok_or_else(|| ParseError::UnknownCastType {
                        span: c.span(),
                        name: c.target_type().to_string(),
                    })?;
            c.set_target(cast_target(id, registry));
            resolve_factor_names(c.inner_mut(), span, registry)
        }
        Factor::Variant(variant) => resolve_variant_names(variant, registry),
        Factor::Group(a) => resolve_arith_names(a, registry),
        Factor::Tuple(fields) => fields
            .iter_mut()
            .try_for_each(|a| resolve_arith_names(a, registry)),
        Factor::TupleProj { tuple, .. } => resolve_arith_names(tuple, registry),
        Factor::VariantRead(read) => resolve_arith_names(read.value_mut(), registry),
    }
}

/// Resolves `variant` to the algebraic data type that declares it, checks
/// that it has one argument per field, and resolves the names in its
/// arguments.
fn resolve_variant_names(
    variant: &mut VariantExpr,
    registry: &TypeRegistry,
) -> Result<(), ParseError> {
    let adt = registry
        .variant_adt(variant.name())
        .ok_or_else(|| ParseError::UnknownVariant {
            span: variant.span(),
            variant: variant.name().to_string(),
        })?;
    variant.set_adt(adt);
    // Checked before assignment substitution, which drops a value nothing
    // reads, so that such a value is checked too.
    let declared = variant.field_types()?.len();
    if variant.args().len() != declared {
        return Err(ParseError::VariantArity {
            span: variant.span(),
            variant: variant.name().to_string(),
            expected: declared,
            found: variant.args().len(),
        });
    }
    variant
        .args_mut()
        .iter_mut()
        .try_for_each(|a| resolve_arith_names(a, registry))
}

/// Replace the `.` in every dotted, inliner-produced relation name with
/// [`INLINER_SEP`], across relation declarations, rule heads, body atoms, and
/// facts.
pub(super) fn normalize_dots(
    relations: &mut [Relation],
    rules: &mut [FlowLogRule],
    raw_facts: &mut [FlowLogRule],
) {
    for rel in relations.iter_mut() {
        if rel.name().contains('.') {
            let renamed = rel.raw_name().replace('.', INLINER_SEP);
            rel.set_name(renamed);
        }
    }
    for rule in rules.iter_mut() {
        normalize_rule_dots(rule);
    }
    for fact in raw_facts.iter_mut() {
        normalize_rule_dots(fact);
    }
}

fn normalize_rule_dots(rule: &mut FlowLogRule) {
    let head = rule.head_mut();
    if head.name().contains('.') {
        head.set_name(head.name().replace('.', INLINER_SEP));
    }
    for a in rule.body_atoms_mut() {
        if a.name().contains('.') {
            a.set_name(a.name().replace('.', INLINER_SEP));
        }
    }
}

/// Separator for inliner-prefixed relation names, replacing the user's `.`
/// (`c.holds` becomes `c\u{b7}holds`). `\u{b7}` (U+00B7) is in Unicode's
/// XID_Continue, so the result stays a valid Rust 2021 identifier; the FlowLog
/// grammar's `identifier` is ASCII-only, so it can never collide with a
/// user-written name.
const INLINER_SEP: &str = "\u{b7}";

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::*;
    use crate::AdtType;
    use crate::Constant;
    use crate::DataType;
    use crate::Rule;
    use crate::Semilattice;
    use crate::assert_err;
    use crate::ast::Atom;
    use crate::ast::Head;
    use crate::ast::Predicate;
    use crate::test_harness::assembled;
    use crate::test_harness::parse_node;

    // --- Declarations ---

    /// Shared tail: an input and an output so assembly gets this far.
    const IO: &str = ".decl In(x: int32) .input In .output R\n";

    #[test]
    fn a_semilattice_relation_with_one_ordered_column_is_accepted() {
        assembled(&format!("{IO}.decl R(k: symbol, v: max<symbol>)")).unwrap();
    }

    #[test]
    fn two_semilattice_columns_are_rejected() {
        assert_err!(
            assembled(&format!("{IO}.decl R(a: min<int32>, b: max<int32>)")),
            ParseError::MultipleSemilatticeColumns { relation, .. } if relation == "R"
        );
    }

    /// The error names the column and the semilattice it was declared with.
    // Cases: semilattice, column type.
    #[rstest]
    #[case(Semilattice::Min, "bool")]
    #[case(Semilattice::Min, "(a: int32, b: bool)")]
    #[case(Semilattice::Max, "bool")]
    #[case(Semilattice::Max, "(a: int32, b: bool)")]
    fn a_semilattice_over_an_unordered_type_is_rejected(
        #[case] semilattice: Semilattice,
        #[case] ty: &str,
    ) {
        let src = format!("{IO}.type T = {ty}\n.decl R(k: int32, v: {semilattice}<T>)");
        assert_err!(
            assembled(&src),
            ParseError::SemilatticeColumnType { column, semilattice: declared, .. }
                if column == "v" && *declared == semilattice
        );
    }

    /// A column merges by a declared semilattice over the type it is
    /// declared to merge, named by that type's own name or by an alias.
    #[rstest]
    #[case("int32")]
    #[case("number")]
    fn a_column_of_its_semilattices_type_is_accepted(#[case] ty: &str) {
        let src = format!("{IO}.extern semilattice gcd<int32>\n.decl R(k: int32, v: gcd<{ty}>)");
        assembled(&src).unwrap();
    }

    #[test]
    fn a_column_of_an_undeclared_semilattice_is_rejected() {
        assert_err!(
            assembled(&format!("{IO}.decl R(k: int32, v: gcd<int32>)")),
            ParseError::UndeclaredSemilattice { relation, column, name, .. }
                if relation == "R" && column == "v" && name == "gcd"
        );
    }

    /// A type stored as the declared one is another type still, as it is
    /// in a rule. The error names both types as written and points at the
    /// declaration.
    // Cases: types, the declared type, the column's type.
    #[rstest]
    #[case::another_primitive("", "int64", "int32")]
    #[case::a_sibling_subtype(
        ".type UserId <: int32\n.type ProductId <: int32\n",
        "UserId",
        "ProductId"
    )]
    #[case::a_subtype_of_it(".type UserId <: int32\n", "int32", "UserId")]
    #[case::another_tuple_of_the_same_fields(
        ".type A = (x: int32, y: int32)\n.type B = (lo: int32, hi: int32)\n",
        "A",
        "B"
    )]
    fn a_column_of_another_type_than_its_semilattices_is_rejected(
        #[case] types: &str,
        #[case] declared_type: &str,
        #[case] column_type: &str,
    ) {
        let declaration = format!(".extern semilattice gcd<{declared_type}>");
        let src = format!("{IO}{types}{declaration}\n.decl R(k: int32, v: gcd<{column_type}>)");
        assert_err!(
            assembled(&src),
            ParseError::SemilatticeTypeMismatch { column, ty, merged, declared, .. }
                if column == "v"
                    && (ty.as_str(), merged.as_str()) == (column_type, declared_type)
                    && src[declared.range()] == declaration
        );
    }

    #[test]
    fn a_semilattice_column_beside_a_choice_domain_is_rejected() {
        assert_err!(
            assembled(&format!("{IO}.decl R(k: int32, v: min<int32>) choice-domain k")),
            ParseError::SemilatticeWithChoiceDomain { relation, .. } if relation == "R"
        );
    }

    // --- Directives ---

    #[test]
    fn a_relation_named_twice_by_one_directive_kind_is_rejected() {
        // Generic over the directive type: a `&str` slice + trivial accessors
        // exercise the dedup directly: no directive structs needed.
        assert_err!(
            check_duplicate_directives(
                &["edge", "path", "edge"],
                DirectiveKind::Output,
                |s| *s,
                |_| Span::DUMMY,
            ),
            ParseError::DuplicateDirective {
                kind: DirectiveKind::Output,
                ..
            }
        );
    }

    #[test]
    fn directives_naming_distinct_relations_are_accepted() {
        assert!(
            check_duplicate_directives(
                &["edge", "path", "node"],
                DirectiveKind::Output,
                |s| *s,
                |_| Span::DUMMY,
            )
            .is_ok()
        );
    }

    #[test]
    fn a_directive_on_an_undeclared_relation_is_rejected() {
        let output: OutputDirective = parse_node(Rule::output_directive, ".output missing_rel");
        assert_err!(
            apply_directives(&mut [], vec![], vec![output], vec![]),
            ParseError::UndeclaredInDirective { .. }
        );
    }

    /// `.input` on a relation with a tuple column is rejected: tuples are built
    /// by rules, never read from EDB files, so the fact-reader codegen never
    /// meets one. A clean assemble-time error, not a codegen panic.
    #[test]
    fn input_on_a_tuple_column_is_rejected() {
        let src = "\
            .type Pair = ( a: symbol, b: symbol )\n\
            .decl In(p: Pair)\n\
            .decl Out(p: Pair)\n\
            .input In(IO=\"file\", filename=\"In.csv\", delimiter=\",\")\n\
            .output Out\n\
            Out(p) :- In(p).\n";
        assert_err!(assembled(src), ParseError::TupleInInput { .. });
    }

    // --- References ---

    /// Build `head(...) :- body_atoms...`. Names are already lowercase, so
    /// canonicalization is a no-op.
    fn rule(head: &str, body_atoms: &[&str]) -> FlowLogRule {
        let rhs = body_atoms
            .iter()
            .map(|n| Predicate::PositiveAtom(Atom::new(n, vec![], 0)))
            .collect();
        FlowLogRule::new(Head::new(head.to_string(), vec![]), rhs)
    }

    #[test]
    fn an_undeclared_body_atom_is_rejected() {
        let relations = vec![Relation::new("foo", vec![])]; // only `foo` declared
        let rules = vec![rule("foo", &["ghost"])];
        assert_err!(
            check_references(&relations, &rules, &[]),
            ParseError::UndeclaredInRule { .. }
        );
    }

    #[test]
    fn an_undeclared_fact_is_rejected() {
        let relations = vec![Relation::new("foo", vec![])];
        assert_err!(
            check_references(&relations, &[], &[rule("ghost", &[])]),
            ParseError::UndeclaredInFact { .. }
        );
    }

    #[test]
    fn a_fully_declared_program_is_accepted() {
        let relations = vec![Relation::new("foo", vec![]), Relation::new("bar", vec![])];
        let rules = vec![rule("foo", &["bar"])];
        assert!(check_references(&relations, &rules, &[]).is_ok());
    }

    /// Returns a program of one rule, `rule`, over an `int32` input `K`, with
    /// `Big`, a subtype of `int64`, and a UDF `f` declared.
    fn program_with_rule(rule: &str) -> String {
        format!(
            ".type Big <: int64\n\
             .extern fn f(a: int32) -> int32\n\
             .decl K(x: int32)\n\
             .decl O(x: int32)\n\
             .input K(IO=\"file\", filename=\"K.csv\", delimiter=\",\")\n\
             .output O\n\
             {rule}\n"
        )
    }

    /// A cast records its target's registry identity and the primitive that
    /// identity erases to: a subtype of `int64` keeps its own identity but
    /// erases to `int64`.
    #[test]
    fn cast_records_its_resolved_target() {
        let program = assembled(&program_with_rule("O(x) :- K(x), as(x, Big) > 0.")).unwrap();
        let Predicate::Compare(cmp) = &program.rules()[0].rhs()[1] else {
            panic!("expected the comparison second");
        };
        let Factor::Cast(cast) = cmp.left().init() else {
            panic!("expected a cast, got {}", cmp.left());
        };
        let big = program.type_registry.lookup("Big").unwrap();
        assert_eq!(
            cast.target().unwrap(),
            &CastTarget::new(big, "big".to_string(), DataType::Int64, Vec::new())
        );
    }

    /// Every position a cast can take is resolved: an undeclared target in
    /// any of them is reported, not left for type checking to trip over.
    // Cases: rule.
    #[rstest]
    #[case::head("O(as(x, Nope)) :- K(x).")]
    #[case::comparison("O(x) :- K(x), as(x, Nope) > 0.")]
    #[case::udf_argument("O(f(as(x, Nope))) :- K(x).")]
    #[case::nested_cast("O(as(as(x, Nope), int32)) :- K(x).")]
    #[case::aggregate_target("O(n) :- K(_), n = sum as(y, Nope) : { K(y) }.")]
    #[case::aggregate_body("O(n) :- K(_), n = count : { K(y), as(y, Nope) > 0 }.")]
    #[case::over_a_tuple_taken_apart("O(a) :- K(x), p = as((x,), Nope), p = (a,).")]
    fn cast_to_an_undeclared_type_is_rejected(#[case] rule: &str) {
        assert_err!(
            assembled(&program_with_rule(rule)),
            ParseError::UnknownCastType { name, .. } if name == "Nope"
        );
    }

    /// A program over the algebraic data type `Sign`, holding `clause`.
    fn sign_program(clause: &str) -> String {
        format!(
            ".type Sign = Neg {{}} | Pos {{}}\n\
             .type Wrap = W {{ inner: Sign }}\n\
             .decl K(x: int32, s: Sign)\n\
             .decl W(w: Wrap)\n\
             .decl O(x: int32, s: Sign)\n\
             .input K(IO=\"file\", filename=\"K.csv\", delimiter=\",\")\n\
             .output O\n\
             {clause}\n"
        )
    }

    #[test]
    fn a_variant_constant_takes_the_type_that_declares_its_variant() {
        let program = assembled(&sign_program("O(x, $Pos()) :- K(x, _).")).unwrap();
        let HeadArg::Arith(arith) = &program.rules()[0].head().head_arguments()[1] else {
            panic!("expected a constant as the head's second argument");
        };
        let Factor::Const(constant) = arith.init() else {
            panic!("expected a constant, got {arith}");
        };
        let sign = AdtType::fieldless("Sign", &["Neg", "Pos"]).data_type();
        assert_eq!(constant, &Constant::new(sign, "Pos"));
    }

    /// Every position a variant constant can take is resolved: an
    /// undeclared variant in any of them is reported, not left for type
    /// checking to trip over.
    // Cases: clause.
    #[rstest]
    #[case::fact("O(1, $Nope()).")]
    #[case::head("O(x, $Nope()) :- K(x, _).")]
    #[case::atom("O(x, s) :- K(x, s), K(x, $Nope()).")]
    #[case::negated_atom("O(x, s) :- K(x, s), !K(x, $Nope()).")]
    #[case::comparison("O(x, s) :- K(x, s), s != $Nope().")]
    #[case::tuple_field("O(x, s) :- K(x, s), (s, x) = ($Nope(), 1).")]
    #[case::aggregate_body("O(n, s) :- K(_, s), n = count : { K(_, $Nope()) }.")]
    #[case::variant_expr("O(x, s) :- K(x, s), s != $Nope(x).")]
    #[case::variant_expr_argument("O(x, s) :- K(x, s), W(w), w != $W($Nope()).")]
    fn an_undeclared_variant_is_rejected(#[case] clause: &str) {
        assert_err!(
            assembled(&sign_program(clause)),
            ParseError::UnknownVariant { variant, .. } if variant == "Nope"
        );
    }

    // Cases: clause, the variant, its number of fields, the number given.
    #[rstest]
    #[case::too_many("O(x, s) :- K(x, s), W(w), w != $W(s, s).", "W", 1, 2)]
    #[case::some_for_a_variant_without_fields("O(x, $Pos(x)) :- K(x, _).", "Pos", 0, 1)]
    #[case::none_for_a_variant_with_fields("O(x, s) :- K(x, s), W(w), w != $W().", "W", 1, 0)]
    #[case::in_a_value_nothing_reads("O(x, s) :- K(x, s), unread = $W(s, s).", "W", 1, 2)]
    #[case::in_a_pattern("O(x, s) :- K(x, s), W($W(s, s)).", "W", 1, 2)]
    fn a_variant_given_another_number_of_arguments_is_rejected(
        #[case] clause: &str,
        #[case] of: &str,
        #[case] declared: usize,
        #[case] given: usize,
    ) {
        assert_err!(
            assembled(&sign_program(clause)),
            ParseError::VariantArity { variant, expected, found, .. }
                if variant == of && *expected == declared && *found == given
        );
    }
}
