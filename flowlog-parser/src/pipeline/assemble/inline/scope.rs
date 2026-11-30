//! What a name written in a component body refers to.
//!
//! - [`Scope`]: the names one instance can see.
//! - [`resolve_qualified`]: resolves a type or relation reference against
//!   a scope.
//! - [`rewrite_rule`]: resolves every relation a rule names.
//! - [`apply_type_env`]: what a type parameter is bound to, as written.
//! - [`qualify`]: names a member under its instance's prefix.

use std::collections::HashMap;
use std::collections::HashSet;

use flowlog_common::Span;

use crate::ast::FlowLogRule;
use crate::error::ParseError;

/// Names and type parameters visible while resolving one component body.
#[derive(Debug, Clone, Copy)]
pub(super) struct Scope<'a> {
    /// What each type parameter of the component is bound to: the argument
    /// as written, not yet resolved.
    pub(super) env: &'a HashMap<String, String>,
    pub(super) prefix: &'a str,
    /// A dotted type beginning with this name refers to this instance itself.
    pub(super) instance: &'a str,
    pub(super) local_decls: &'a HashSet<String>,
    /// Bare type names in this set resolve under the instance prefix.
    pub(super) local_types: &'a HashSet<String>,
    pub(super) nested_inits: &'a HashSet<String>,
    /// Lowercase instance names mapped to absolute prefixes. Nested instances
    /// shadow these names when resolving a dotted reference.
    pub(super) enclosing_instances: &'a HashMap<String, String>,
    /// Lowercase relation names mapped to qualified names in enclosing scopes.
    /// Bare references fall back here when no local declaration exists.
    pub(super) enclosing_decls: &'a HashMap<String, String>,
    /// How many instances this scope is nested in, itself included; 0 at
    /// top level.
    pub(super) depth: usize,
    /// The top-level `.init` whose expansion this scope is part of.
    pub(super) root: Span,
}

/// Returns `name` as a member of `prefix`: `prefix.name`, or `name` itself
/// when `prefix` is empty, as it is at top level.
pub(super) fn qualify(prefix: &str, name: &str) -> String {
    if prefix.is_empty() {
        name.to_string()
    } else {
        format!("{prefix}.{name}")
    }
}

/// Returns what `env` binds the type parameter `name` to, or `name` itself
/// when it is no parameter. Only a whole name is one: `C.Item` is not a
/// use of `C`. The result is a name as written, yet to be resolved in the
/// scope that uses it.
pub(super) fn apply_type_env(env: &HashMap<String, String>, name: &str) -> String {
    env.get(name).cloned().unwrap_or_else(|| name.to_string())
}

/// Returns the name that `name`, written at `span` in `scope`, refers to.
/// One resolver serves both namespaces; `strict` selects which:
///
/// - **types** (`strict = false`): attribute types, alias / `.type`
///   parents. Lenient: an unrecognised name passes through to be
///   resolved later by the global `TypeRegistry`.
/// - **relations** (`strict = true`): rule heads, body atoms, directive
///   targets. A dotted ref whose head is not a nested-init is rejected
///   with [`ParseError::UnresolvedQualifiedRef`].
///
/// Resolution cases, in precedence order:
/// 1. *(types only)* exact match against a type-param -> what the
///    parameter is bound to, resolved by cases 2 to 8
/// 2. dotted, head matches a nested-init -> `prefix.head.rest`
/// 3. dotted, head matches a sibling/enclosing-scope instance ->
///    `that-instance-prefix.rest` (e.g. `basic.SubtypeOf` inside a
///    component instantiated alongside the global `.init basic`)
/// 4. *(types only)* dotted, head matches this instance's own name ->
///    `prefix.rest` (self-reference: the member type is supplied by this
///    instance's own/inherited `.type`s, e.g. `configuration.Context`
///    written inside the component instantiated as `configuration`)
/// 5. dotted, none of the above -> pass through (types) / error (relations)
/// 6. single segment matching a local `.type` *(types)* or a local `.decl`
///    *(relations)* -> `prefix.name`
/// 7. *(relations only)* single segment matching a relation declared in an
///    enclosing instance -> that instance's qualified name
/// 8. otherwise -> unchanged, resolved later via the global registry
///
/// The nested-init check (2) precedes the enclosing check (3) so an inner
/// instance shadows an outer one of the same name.
///
/// Type parameters follow Souffle. Only a whole name is a parameter, so
/// the head of a dotted name is an instance or nothing. A parameter is
/// bound to a name as written where the component is instantiated or
/// inherited; that name is resolved here, in the scope that uses it, and
/// is not looked up as a parameter again. The two namespaces do not mix:
/// a type is never taken for a member relation of its name.
///
/// Errors only for a relation, when it is dotted and begins with no
/// instance (5).
pub(super) fn resolve_qualified(
    name: &str,
    span: Span,
    scope: &Scope<'_>,
    strict: bool,
) -> Result<String, ParseError> {
    if !strict && let Some(bound) = scope.env.get(name) {
        return resolve_bound(bound, span, scope);
    }
    if let Some((head, rest)) = name.split_once('.') {
        let instance = head.to_lowercase();
        if scope.nested_inits.contains(&instance) {
            return Ok(format!("{}.{}.{}", scope.prefix, head, rest));
        }
        if let Some(instance_prefix) = scope.enclosing_instances.get(&instance) {
            return Ok(format!("{instance_prefix}.{rest}"));
        }
        if !strict {
            if head.eq_ignore_ascii_case(scope.instance) {
                return Ok(format!("{}.{}", scope.prefix, rest));
            }
            return Ok(name.to_string());
        }
        return Err(ParseError::UnresolvedQualifiedRef {
            span,
            path: name.to_string(),
        });
    }
    let key = name.to_lowercase();
    let members = if strict {
        scope.local_decls
    } else {
        scope.local_types
    };
    if members.contains(&key) {
        return Ok(qualify(scope.prefix, name));
    }
    // A bare relation reference that isn't local resolves to a relation
    // declared in an enclosing instance, if one exists (Souffle lexical
    // scoping). Types are excluded: they fall through to the registry.
    if strict && let Some(qualified) = scope.enclosing_decls.get(&key) {
        return Ok(qualified.clone());
    }
    Ok(name.to_string())
}

/// Returns the type that `name`, which a type parameter is bound to,
/// refers to in `scope`.
fn resolve_bound(name: &str, span: Span, scope: &Scope<'_>) -> Result<String, ParseError> {
    let no_parameters = HashMap::new();
    let scope = Scope {
        env: &no_parameters,
        ..*scope
    };
    resolve_qualified(name, span, &scope, /* strict */ false)
}

/// Resolves the relation named by the head of `rule` and by each atom of
/// its body, atoms inside an aggregate included.
///
/// Errors if one is dotted and begins with no instance.
pub(super) fn rewrite_rule(rule: &mut FlowLogRule, scope: &Scope<'_>) -> Result<(), ParseError> {
    // Resolve on `raw_name()`, not `name()`: `resolve_qualified` reports its
    // input verbatim in `UnresolvedQualifiedRef`, so feeding it the surface
    // spelling makes that diagnostic echo what the user wrote. The result is
    // lowercased here so that the `!= name()` check compares like with like.
    let head = rule.head_mut();
    let rewritten =
        resolve_qualified(head.raw_name(), head.span(), scope, /* strict */ true)?.to_lowercase();
    if rewritten != head.name() {
        head.set_name(rewritten);
    }
    for atom in rule.body_atoms_mut() {
        let rewritten =
            resolve_qualified(atom.raw_name(), atom.span(), scope, /* strict */ true)?
                .to_lowercase();
        if rewritten != atom.name() {
            atom.set_name(rewritten);
        }
    }
    Ok(())
}

// =============================================================================
// Tests
// =============================================================================

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::*;
    use crate::assert_err;
    use crate::test_harness::parse_rule;

    /// Runs `check` on the scope of the instance `me`, nested in `outer`,
    /// of a component with the parameters `T` (bound to `number`), `C`
    /// (to `cfg`), `L` (to `Node`), `A` (to `T`), `E` (to `Edge`), and
    /// `basic` (to `symbol`). It declares the relation `Edge` and the type
    /// `Node`, and nests the instances `sub` and `shadow`. Around it are
    /// the instances `basic` (top level), `sib` and `shadow` (in `outer`),
    /// and the relation `Up` of `outer`.
    fn in_scope<R>(check: impl FnOnce(&Scope<'_>) -> R) -> R {
        let owned = |names: &[&str]| -> HashSet<String> {
            names.iter().map(|name| (*name).to_string()).collect()
        };
        let table = |pairs: &[(&str, &str)]| -> HashMap<String, String> {
            pairs
                .iter()
                .map(|&(key, value)| (key.to_string(), value.to_string()))
                .collect()
        };
        let env = table(&[
            ("T", "number"),
            ("C", "cfg"),
            ("L", "Node"),
            ("A", "T"),
            ("E", "Edge"),
            ("basic", "symbol"),
        ]);
        let local_decls = owned(&["edge"]);
        let local_types = owned(&["node"]);
        let nested_inits = owned(&["sub", "shadow"]);
        let enclosing_instances = table(&[
            ("basic", "basic"),
            ("sib", "outer.sib"),
            ("shadow", "outer.shadow"),
        ]);
        let enclosing_decls = table(&[("up", "outer.Up")]);
        check(&Scope {
            env: &env,
            prefix: "outer.me",
            instance: "me",
            local_decls: &local_decls,
            local_types: &local_types,
            nested_inits: &nested_inits,
            enclosing_instances: &enclosing_instances,
            enclosing_decls: &enclosing_decls,
            depth: 2,
            root: Span::DUMMY,
        })
    }

    fn resolve(name: &str, strict: bool) -> Result<String, ParseError> {
        in_scope(|scope| resolve_qualified(name, Span::DUMMY, scope, strict))
    }

    // Cases: prefix, name, the qualified name.
    #[rstest]
    #[case("c", "Edge", "c.Edge")]
    #[case("outer.c", "Edge", "outer.c.Edge")]
    #[case("", "Edge", "Edge")]
    fn qualify_puts_a_name_under_its_prefix(
        #[case] prefix: &str,
        #[case] name: &str,
        #[case] expected: &str,
    ) {
        assert_eq!(qualify(prefix, name), expected);
    }

    // Cases: the type name written, what it resolves to.
    #[rstest]
    #[case::type_parameter("T", "number")]
    #[case::member_of_a_nested_instance("sub.X", "outer.me.sub.X")]
    #[case::member_of_a_top_level_instance("basic.X", "basic.X")]
    #[case::member_of_an_enclosing_instance("sib.X", "outer.sib.X")]
    #[case::nested_instance_shadows_an_enclosing_one("shadow.X", "outer.me.shadow.X")]
    #[case::member_of_this_instance_by_its_name("me.X", "outer.me.X")]
    #[case::member_of_a_type_parameter_is_as_written("C.Item", "C.Item")]
    #[case::type_parameter_named_as_an_instance("basic", "symbol")]
    #[case::type_parameter_bound_to_a_local_type("L", "outer.me.Node")]
    #[case::type_parameter_bound_to_a_parameters_name("A", "T")]
    #[case::type_parameter_bound_to_a_local_relations_name("E", "Edge")]
    #[case::member_of_nothing_known("other.X", "other.X")]
    #[case::local_type("Node", "outer.me.Node")]
    #[case::local_type_in_another_case("NODE", "outer.me.NODE")]
    #[case::local_relation_is_no_type("Edge", "Edge")]
    #[case::enclosing_relation_is_no_type("Up", "Up")]
    #[case::global_or_builtin("symbol", "symbol")]
    fn a_type_name_resolves_in_scope(#[case] written: &str, #[case] expected: &str) {
        assert_eq!(resolve(written, /* strict */ false).unwrap(), expected);
    }

    // Cases: the relation name written, what it resolves to.
    #[rstest]
    #[case::member_of_a_nested_instance("sub.R", "outer.me.sub.R")]
    #[case::member_of_a_top_level_instance("basic.R", "basic.R")]
    #[case::member_of_an_enclosing_instance("sib.R", "outer.sib.R")]
    #[case::nested_instance_shadows_an_enclosing_one("shadow.R", "outer.me.shadow.R")]
    #[case::local_relation("Edge", "outer.me.Edge")]
    #[case::enclosing_relation("Up", "outer.Up")]
    #[case::global_relation("Global", "Global")]
    #[case::type_parameter_is_no_relation("T", "T")]
    #[case::local_type_is_no_relation("Node", "Node")]
    fn a_relation_name_resolves_in_scope(#[case] written: &str, #[case] expected: &str) {
        assert_eq!(resolve(written, /* strict */ true).unwrap(), expected);
    }

    /// A dotted relation must begin with an instance. What a dotted type
    /// may also begin with (this instance's own name, a type parameter, or
    /// a name left for the type registry) is no instance.
    #[rstest]
    #[case::this_instance_by_its_name("me.R")]
    #[case::type_parameter("C.R")]
    #[case::nothing_known("other.R")]
    fn a_dotted_relation_through_no_instance_is_rejected(#[case] written: &str) {
        assert_err!(
            resolve(written, /* strict */ true),
            ParseError::UnresolvedQualifiedRef { path, .. } if path == written
        );
    }

    /// Every relation a rule names is resolved: its head, its body atoms,
    /// and the atoms inside an aggregate.
    #[test]
    fn rewrite_rule_resolves_every_relation_the_rule_names() {
        let mut rule = parse_rule("Edge(x, n) :- sub.R(x), n = count : { Up(y), y > x }.");
        in_scope(|scope| rewrite_rule(&mut rule, scope)).unwrap();
        assert_eq!(rule.head().name(), "outer.me.edge");
        let atoms: Vec<&str> = rule.body_atoms().iter().map(|atom| atom.name()).collect();
        assert_eq!(atoms, ["outer.me.sub.r", "outer.up"]);
    }

    #[test]
    fn rewrite_rule_rejects_a_relation_it_cannot_resolve() {
        let mut rule = parse_rule("Edge(x) :- other.R(x).");
        assert_err!(
            in_scope(|scope| rewrite_rule(&mut rule, scope)),
            ParseError::UnresolvedQualifiedRef { path, .. } if path == "other.R"
        );
    }
}
