//! Component inheritance.
//!
//! - [`find_component`]: the component an `.init` or a supertype list
//!   names.
//! - [`lineage`]: a component with every component it inherits from.
//! - [`flatten`]: their bodies spliced into the one body an instance
//!   expands, with each type name resolved and each `.override` applied.

use std::collections::HashMap;
use std::collections::HashSet;

use flowlog_common::Span;

use super::scope::Scope;
use super::scope::apply_type_env;
use super::scope::resolve_qualified;
use crate::Item;
use crate::declaration::CompDecl;
use crate::declaration::InitDecl;
use crate::declaration::OverrideDecl;
use crate::declaration::Relation;
use crate::error::ParseError;

/// Looks up the component an `.init` or a supertype list names at `span`
/// with `arg_count` type arguments.
///
/// Errors if no component has that name, or if it takes a different
/// number of type parameters.
pub(super) fn find_component<'a>(
    components: &'a HashMap<String, CompDecl>,
    name: &str,
    arg_count: usize,
    span: Span,
) -> Result<&'a CompDecl, ParseError> {
    let comp = components
        .get(name)
        .ok_or_else(|| ParseError::UnknownComponent {
            span,
            name: name.to_string(),
        })?;
    if comp.type_params.len() != arg_count {
        return Err(ParseError::ComponentArityMismatch {
            span,
            name: name.to_string(),
            expected: comp.type_params.len(),
            found: arg_count,
        });
    }
    Ok(comp)
}

/// Returns `comp` and every component it inherits from, each after the
/// ones it inherits. A component reached along two paths is listed twice.
///
/// Errors if a supertype is unknown, is given the wrong number of type
/// arguments, or inherits from the component that names it.
pub(super) fn lineage<'a>(
    comp: &'a CompDecl,
    components: &'a HashMap<String, CompDecl>,
) -> Result<Vec<&'a CompDecl>, ParseError> {
    let mut ancestors = Vec::new();
    collect_lineage(comp, components, &mut HashSet::new(), &mut ancestors)?;
    Ok(ancestors)
}

/// Appends the lineage of `comp` to `ancestors`. `path` holds the
/// components between the one `lineage` was asked about and `comp`: one
/// that turns up on its own path inherits from itself, while one reached
/// along two paths does not.
fn collect_lineage<'a>(
    comp: &'a CompDecl,
    components: &'a HashMap<String, CompDecl>,
    path: &mut HashSet<&'a str>,
    ancestors: &mut Vec<&'a CompDecl>,
) -> Result<(), ParseError> {
    if !path.insert(&comp.name) {
        return Err(ParseError::CircularInheritance {
            span: comp.span,
            name: comp.name.clone(),
        });
    }
    for super_ref in &comp.supertypes {
        let parent = find_component(
            components,
            &super_ref.name,
            super_ref.args.len(),
            super_ref.span,
        )?;
        collect_lineage(parent, components, path, ancestors)?;
    }
    path.remove(comp.name.as_str());
    ancestors.push(comp);
    Ok(())
}

/// Returns the body an instance of `comp` expands: the items of each
/// component it inherits from, in the order written, then its own.
///
/// Every type name is resolved here, once, in the scope of the component
/// that wrote it, so a later step must not resolve it again. `scope` is
/// `comp`'s: its `env` binds `comp`'s type parameters.
///
/// A parent gets an `env` of its own, holding its parameters and nothing
/// of `comp`'s, as in Souffle. Each is bound to the supertype argument as
/// written, or to what `comp` binds the argument to when it is one of
/// `comp`'s own parameters: what the name refers to is settled where the
/// parent uses it.
///
/// The `.override`s of `comp` are checked and applied, and none is left
/// in the body.
///
/// Requires [`lineage`] to have accepted `comp`: it is what rules out a
/// component that inherits from itself.
pub(super) fn flatten(
    comp: &CompDecl,
    scope: &Scope<'_>,
    components: &HashMap<String, CompDecl>,
) -> Result<Vec<Item>, ParseError> {
    // Parents splice in the order written, so a later parent's rules
    // follow an earlier one's exactly as if the bodies were concatenated.
    let mut body = Vec::new();
    for super_ref in &comp.supertypes {
        let parent = find_component(
            components,
            &super_ref.name,
            super_ref.args.len(),
            super_ref.span,
        )?;
        let args = super_ref
            .args
            .iter()
            .map(|arg| apply_type_env(scope.env, arg));
        let parent_env: HashMap<String, String> =
            parent.type_params.iter().cloned().zip(args).collect();
        let parent_scope = Scope {
            env: &parent_env,
            ..*scope
        };
        body.extend(flatten(parent, &parent_scope, components)?);
    }

    apply_overrides(comp, &mut body)?;

    for item in &comp.body {
        // An override has served its purpose and must not reach an instance
        // or a component that later inherits this body.
        if !matches!(item, Item::Override(_)) {
            body.push(resolve_type_names(item.clone(), scope)?);
        }
    }
    Ok(body)
}

/// Resolves every type name `item` holds, as written in `scope`. A rule, a
/// fact, or a directive names no type, and a nested component binds its
/// own when it is instantiated.
fn resolve_type_names(item: Item, scope: &Scope<'_>) -> Result<Item, ParseError> {
    match item {
        Item::Decl(mut relation) => {
            for attribute in relation.attributes_mut() {
                let type_name = resolve_qualified(
                    attribute.type_name(),
                    attribute.type_span(),
                    scope,
                    /* strict */ false,
                )?;
                attribute.set_type_name(type_name);
            }
            Ok(Item::Decl(relation))
        }
        Item::Type(mut decl) => {
            let span = decl.span();
            for type_name in decl.type_names_mut() {
                *type_name = resolve_qualified(type_name, span, scope, /* strict */ false)?;
            }
            Ok(Item::Type(decl))
        }
        // A nested `.init` hands its enclosing component's type parameters
        // on to the component it names, as written: the name of a component
        // must stay one, and a type is resolved by the instance that uses
        // it.
        Item::Init(init) => Ok(Item::Init(InitDecl {
            instance: init.instance,
            comp: apply_type_env(scope.env, &init.comp),
            args: init
                .args
                .iter()
                .map(|arg| apply_type_env(scope.env, arg))
                .collect(),
            span: init.span,
        })),
        other @ (Item::Rule(_)
        | Item::Fact(_)
        | Item::Input(_)
        | Item::Output(_)
        | Item::Printsize(_)
        | Item::ExternFn(_)
        | Item::ExternSemilattice(_)
        | Item::Comp(_)
        | Item::Override(_)) => Ok(other),
    }
}

/// Applies the `.override`s of `comp` to the body it inherits: each named
/// relation loses its inherited rules and facts and keeps its `.decl`.
///
/// Errors if an `.override` names a relation that `comp` also declares,
/// that it does not inherit, or that is not declared `overridable`.
fn apply_overrides(comp: &CompDecl, inherited: &mut Vec<Item>) -> Result<(), ParseError> {
    // Keyed by the relation's canonical name. A relation overridden twice
    // counts once, as in Souffle.
    let mut overrides: HashMap<String, &OverrideDecl> = HashMap::new();
    for item in &comp.body {
        if let Item::Override(decl) = item {
            overrides.entry(decl.name.to_lowercase()).or_insert(decl);
        }
    }
    if overrides.is_empty() {
        return Ok(());
    }

    let inherited_decls = decl_map(inherited);
    let own_decls = decl_map(&comp.body);
    for (name, decl) in &overrides {
        // A local `.decl` would shadow the inherited one and make the
        // override target ambiguous: reject.
        if let Some(prior) = own_decls.get(name.as_str()) {
            return Err(ParseError::OverrideRedeclaresRelation {
                span: decl.span,
                prior: prior.span(),
                name: decl.name.clone(),
            });
        }
        let Some(target) = inherited_decls.get(name.as_str()) else {
            return Err(ParseError::OverrideUnknownRelation {
                span: decl.span,
                name: decl.name.clone(),
            });
        };
        if target.overridable().is_none() {
            return Err(ParseError::OverrideOfNonOverridable {
                span: decl.span,
                prior: target.span(),
                name: decl.name.clone(),
            });
        }
    }

    inherited.retain(|item| match item {
        Item::Rule(rule) | Item::Fact(rule) => !overrides.contains_key(rule.head().name()),
        Item::Decl(_)
        | Item::Type(_)
        | Item::Input(_)
        | Item::Output(_)
        | Item::Printsize(_)
        | Item::ExternFn(_)
        | Item::ExternSemilattice(_)
        | Item::Init(_)
        | Item::Comp(_)
        | Item::Override(_) => true,
    });
    Ok(())
}

/// Returns a body's `.decl` items by canonical (lowercased) name.
fn decl_map(items: &[Item]) -> HashMap<&str, &Relation> {
    items
        .iter()
        .filter_map(|item| match item {
            Item::Decl(relation) => Some((relation.name(), relation)),
            Item::Type(_)
            | Item::Rule(_)
            | Item::Fact(_)
            | Item::Input(_)
            | Item::Output(_)
            | Item::Printsize(_)
            | Item::ExternFn(_)
            | Item::ExternSemilattice(_)
            | Item::Init(_)
            | Item::Comp(_)
            | Item::Override(_) => None,
        })
        .collect()
}

// =============================================================================
// Tests
// =============================================================================

#[cfg(test)]
mod tests {
    use flowlog_common::FileId;
    use rstest::rstest;

    use super::*;
    use crate::Node;
    use crate::Rule;
    use crate::assert_err;
    use crate::test_harness::parse_pair;

    /// The components `source` defines, by name.
    fn components(source: &str) -> HashMap<String, CompDecl> {
        let root = Node::new(parse_pair(Rule::main_grammar, source), FileId::new(0));
        let mut components = HashMap::new();
        for node in root.children() {
            if node.rule() == Rule::comp_decl {
                let comp = CompDecl::from_parsed_rule(node).unwrap();
                components.insert(comp.name.clone(), comp);
            }
        }
        components
    }

    /// Flattens the component `name` of `source` as the instance `d`, which
    /// binds its type parameters by `env`, declares the member types
    /// `local_types`, and sees the enclosing instance `cfg` of `o`.
    fn flattened(
        source: &str,
        name: &str,
        env: &[(&str, &str)],
        local_types: &[&str],
    ) -> Result<Vec<Item>, ParseError> {
        let components = components(source);
        let env: HashMap<String, String> = env
            .iter()
            .map(|&(param, bound)| (param.to_string(), bound.to_string()))
            .collect();
        let local_types: HashSet<String> = local_types.iter().map(|ty| ty.to_string()).collect();
        let instances = HashMap::from([("cfg".to_string(), "o.cfg".to_string())]);
        let (no_names, no_decls) = (HashSet::new(), HashMap::new());
        let scope = Scope {
            env: &env,
            prefix: "d",
            instance: "d",
            local_decls: &no_names,
            local_types: &local_types,
            nested_inits: &no_names,
            enclosing_instances: &instances,
            enclosing_decls: &no_decls,
        };
        flatten(&components[name], &scope, &components)
    }

    /// Each item in a line, down to what these tests tell apart: a relation
    /// or a type with the types it names, a rule or a fact as it displays
    /// (its head by canonical name), an instance with its arguments.
    fn rendered(items: &[Item]) -> Vec<String> {
        items
            .iter()
            .map(|item| match item {
                Item::Decl(relation) => {
                    let types: Vec<&str> = relation
                        .attributes()
                        .iter()
                        .map(|attribute| attribute.type_name())
                        .collect();
                    format!(".decl {}({})", relation.raw_name(), types.join(", "))
                }
                Item::Type(decl) => {
                    let mut decl = decl.clone();
                    let name = decl.name().to_string();
                    let types: Vec<String> = decl.type_names_mut().map(|ty| ty.clone()).collect();
                    format!(".type {name}({})", types.join(", "))
                }
                Item::Rule(rule) => rule.to_string(),
                Item::Fact(fact) => format!("{}.", fact.head()),
                Item::Init(init) => {
                    format!(
                        ".init {} = {}<{}>",
                        init.instance,
                        init.comp,
                        init.args.join(", ")
                    )
                }
                Item::Input(_)
                | Item::Output(_)
                | Item::Printsize(_)
                | Item::ExternFn(_)
                | Item::ExternSemilattice(_)
                | Item::Comp(_)
                | Item::Override(_) => "other".to_string(),
            })
            .collect()
    }

    // --- `find_component` ---

    #[test]
    fn find_component_returns_the_component_named() {
        let components = components(".comp Pair<K, V> { }");
        let found = find_component(&components, "Pair", 2, Span::DUMMY).unwrap();
        assert_eq!(found.name, "Pair");
    }

    #[test]
    fn find_component_rejects_an_unknown_name() {
        assert_err!(
            find_component(&HashMap::new(), "Pair", 0, Span::DUMMY),
            ParseError::UnknownComponent { name, .. } if name == "Pair"
        );
    }

    #[test]
    fn find_component_rejects_a_wrong_argument_count() {
        let components = components(".comp Pair<K, V> { }");
        assert_err!(
            find_component(&components, "Pair", 1, Span::DUMMY),
            ParseError::ComponentArityMismatch {
                expected: 2,
                found: 1,
                ..
            }
        );
    }

    // --- `lineage` ---

    fn lineage_names(source: &str, name: &str) -> Result<Vec<String>, ParseError> {
        let components = components(source);
        let ancestors = lineage(&components[name], &components)?;
        Ok(ancestors.iter().map(|comp| comp.name.clone()).collect())
    }

    /// An ancestor reached through two parents is no cycle, and is listed
    /// once for each path, ahead of the component that inherits it.
    #[test]
    fn lineage_lists_a_shared_ancestor_once_per_path() {
        let source = ".comp A { } .comp B : A { } .comp C : A { } .comp D : B, C { }";
        assert_eq!(
            lineage_names(source, "D").unwrap(),
            ["A", "B", "A", "C", "D"]
        );
    }

    // Cases: source, the component asked about.
    #[rstest]
    #[case::through_the_first_parent(".comp A : B { } .comp B : A { }", "A")]
    #[case::through_the_second_parent(".comp Leaf { } .comp A : Leaf, B { } .comp B : A { }", "A")]
    #[case::of_itself(".comp A : A { }", "A")]
    fn lineage_rejects_a_component_that_inherits_from_itself(
        #[case] source: &str,
        #[case] name: &str,
    ) {
        assert_err!(
            lineage_names(source, name),
            ParseError::CircularInheritance { name: cyclic, .. } if cyclic == name
        );
    }

    #[test]
    fn lineage_rejects_an_unknown_supertype() {
        assert_err!(
            lineage_names(".comp A : Missing { }", "A"),
            ParseError::UnknownComponent { name, .. } if name == "Missing"
        );
    }

    // --- `flatten`: splicing and type names ---

    /// Parents splice in the order written, ahead of the component's own
    /// body, and each binds its own type arguments.
    #[test]
    fn flatten_splices_each_parent_with_its_own_type_arguments() {
        let source = "
            .comp Left<T> { .decl L(x: T) }
            .comp Right<U> { .decl R(x: U) }
            .comp Both : Left<number>, Right<symbol> { .decl B(x: number) }
        ";
        let items = flattened(source, "Both", &[], &[]).unwrap();
        assert_eq!(
            rendered(&items),
            [".decl L(number)", ".decl R(symbol)", ".decl B(number)"]
        );
    }

    /// A relation two parents declare is spliced twice: flattening does not
    /// merge the two, so the redefinition is there to be rejected.
    #[test]
    fn flatten_keeps_a_relation_both_parents_declare() {
        let source = "
            .comp Left { .decl Foo(x: number) }
            .comp Right { .decl Foo(x: number) }
            .comp Both : Left, Right { }
        ";
        let items = flattened(source, "Both", &[], &[]).unwrap();
        assert_eq!(rendered(&items), [".decl Foo(number)", ".decl Foo(number)"]);
    }

    /// A supertype's argument reaches every kind of item that names a
    /// type.
    // Cases: the member of `Base<T>`, the same member in `Derived`.
    #[rstest]
    #[case::decl(".decl R(x: T)", ".decl R(number)")]
    #[case::alias(".type M = T", ".type M(number)")]
    #[case::subtype(".type M <: T", ".type M(number)")]
    #[case::tuple(".type M = (x: T, y: symbol)", ".type M(number, symbol)")]
    #[case::init(".init inner = Other<T>", ".init inner = Other<number>")]
    fn flatten_binds_a_supertype_argument_in_every_item(
        #[case] member: &str,
        #[case] expected: &str,
    ) {
        let source = format!(
            ".comp Other<X> {{ }} .comp Base<T> {{ {member} }} .comp Derived : Base<number> {{ }}"
        );
        let items = flattened(&source, "Derived", &[], &[]).unwrap();
        assert_eq!(rendered(&items), [expected]);
    }

    /// A parameter bound to an outer type keeps that type when the
    /// deriving component has a parameter of the same name: `Base`'s `T`
    /// is the outer `V`, not what `Mid` binds its own `V` to.
    // Cases: the member of `Base<T>`, the same member in `Mid<V, symbol>`.
    #[rstest]
    #[case::decl(".decl R(x: T)", ".decl R(V)")]
    #[case::alias(".type M = T", ".type M(V)")]
    #[case::tuple(".type M = (x: T)", ".type M(V)")]
    fn flatten_binds_a_type_parameter_once(#[case] member: &str, #[case] expected: &str) {
        let source = format!(".comp Base<T> {{ {member} }} .comp Mid<U, V> : Base<U> {{ }}");
        let items = flattened(&source, "Mid", &[("U", "V"), ("V", "symbol")], &[]).unwrap();
        assert_eq!(rendered(&items), [expected]);
    }

    /// Only a whole name is a parameter, as in Souffle: `C.Item` is not a
    /// use of `C` and stays as written.
    // Cases: the member of `Base<C>`, the same member in `Derived`.
    #[rstest]
    #[case::decl(".decl R(x: C.Item)", ".decl R(C.Item)")]
    #[case::alias(".type M = C.Item", ".type M(C.Item)")]
    #[case::tuple(".type M = (x: C.Item)", ".type M(C.Item)")]
    fn flatten_leaves_a_member_of_a_type_parameter_as_written(
        #[case] member: &str,
        #[case] expected: &str,
    ) {
        let source = format!(".comp Base<C> {{ {member} }} .comp Derived : Base<cfg> {{ }}");
        let items = flattened(&source, "Derived", &[], &[]).unwrap();
        assert_eq!(rendered(&items), [expected]);
    }

    /// A supertype argument may name a member type of the deriving
    /// component: the parent's body is resolved in the same instance.
    #[test]
    fn flatten_resolves_a_supertype_argument_in_the_deriving_component() {
        let source = "
            .comp Base<T> { .decl R(x: T) }
            .comp Derived : Base<Local> { .type Local = symbol }
        ";
        let items = flattened(source, "Derived", &[], &["local"]).unwrap();
        assert_eq!(
            rendered(&items),
            [".decl R(d.Local)", ".type Local(symbol)"]
        );
    }

    /// A type argument is handed on as written and resolved where it is
    /// used: `cfg.Item` names a member of the enclosing instance `o.cfg`
    /// whether the component uses its parameter itself or a component it
    /// inherits from does.
    // Cases: the components, the one flattened with `U` bound to `cfg.Item`.
    #[rstest]
    #[case::used_by_the_component(".comp Direct<U> { .decl R(x: U) }", "Direct")]
    #[case::used_by_a_parent(
        ".comp Base<T> { .decl R(x: T) } .comp Derived<U> : Base<U> { }",
        "Derived"
    )]
    fn flatten_resolves_a_type_argument_where_it_is_used(#[case] source: &str, #[case] name: &str) {
        let items = flattened(source, name, &[("U", "cfg.Item")], &[]).unwrap();
        assert_eq!(rendered(&items), [".decl R(o.cfg.Item)"]);
    }

    /// Only a whole name is a parameter, as in Souffle, so a dotted
    /// argument is handed on as written even when it begins with one:
    /// `c.Item` is a member of the instance `c`.
    #[test]
    fn flatten_hands_a_dotted_argument_on_as_written() {
        let source = ".comp Reader<X> { } .comp Outer<c> { .init r = Reader<c.Item> }";
        let items = flattened(source, "Outer", &[("c", "number")], &[]).unwrap();
        assert_eq!(rendered(&items), [".init r = Reader<c.Item>"]);
    }

    /// What a parameter is bound to is resolved in the instance, as in
    /// Souffle, so a member type of the same name takes it: here `T`,
    /// bound to an outer `Value`, becomes the member `Value` and the
    /// alias names itself.
    #[test]
    fn flatten_resolves_a_bound_name_to_a_member_type_of_that_name() {
        let source = ".comp Box<T> { .type Value = T .decl R(x: Value) }";
        let items = flattened(source, "Box", &[("T", "Value")], &["value"]).unwrap();
        assert_eq!(
            rendered(&items),
            [".type Value(d.Value)", ".decl R(d.Value)"]
        );
    }

    /// A parameter that names a component stays the component's name, even
    /// when the deriving component has a member type of that name.
    #[test]
    fn flatten_hands_a_component_argument_on_as_written() {
        let source = "
            .comp Config { }
            .comp Base<C> { .init child = C }
            .comp Derived : Base<Config> { .type Config = symbol }
        ";
        let items = flattened(source, "Derived", &[], &["config"]).unwrap();
        assert_eq!(
            rendered(&items),
            [".init child = Config<>", ".type Config(symbol)"]
        );
    }

    /// A nested instance takes a supertype argument as written, not as the
    /// deriving component's member, so it resolves the name for itself.
    #[test]
    fn flatten_hands_a_supertype_argument_on_to_a_nested_instance_as_written() {
        let source = "
            .comp Leaf<X> { }
            .comp Base<T> { .init child = Leaf<T> }
            .comp Derived : Base<Local> { .type Local = symbol }
        ";
        let items = flattened(source, "Derived", &[], &["local"]).unwrap();
        assert_eq!(
            rendered(&items),
            [".init child = Leaf<Local>", ".type Local(symbol)"]
        );
    }

    /// A parent's body sees its own type parameters only, as in Souffle:
    /// a name that is a parameter of the deriving component is, in the
    /// parent, whatever else has that name.
    #[test]
    fn flatten_does_not_bind_a_deriving_components_parameter_in_a_parent() {
        let source = ".comp Base { .decl R(x: T) } .comp Derived<T> : Base { }";
        let items = flattened(source, "Derived", &[("T", "number")], &[]).unwrap();
        assert_eq!(rendered(&items), [".decl R(T)"]);
    }

    // --- `flatten`: `.override` ---

    /// The rules and facts left for `Foo` once the `.override`s along the
    /// lineage are applied.
    // Cases: source, the component flattened, its rules and facts.
    #[rstest]
    #[case::drops_the_parents_facts(
        ".comp Base { .decl Foo(x: number) overridable  Foo(1). Foo(2). }
         .comp Sub : Base { .override Foo  Foo(10). }",
        "Sub",
        &["foo(10)."]
    )]
    #[case::drops_the_parents_rules(
        ".comp Base { .decl Foo(x: number) overridable  Foo(x) :- Seed(x). }
         .comp Sub : Base { .override Foo  Foo(x) :- Other(x). }",
        "Sub",
        &["foo(x) :- Other(x)."]
    )]
    #[case::leaves_other_relations_alone(
        ".comp Left { .decl Keep(x: number)  Keep(x) :- Src(x). }
         .comp Right { .decl Foo(x: number) overridable  Foo(x) :- Src(x). }
         .comp Both : Left, Right { .override Foo  Foo(x) :- Other(x). }",
        "Both",
        &["keep(x) :- Src(x).", "foo(x) :- Other(x)."]
    )]
    #[case::does_nothing_without_an_override(
        ".comp Base { .decl Foo(x: number) overridable  Foo(1). }
         .comp Sub : Base { }",
        "Sub",
        &["foo(1)."]
    )]
    #[case::reaches_a_component_that_inherits_it(
        ".comp Top { .decl Foo(x: number) overridable  Foo(1). }
         .comp Mid : Top { .override Foo  Foo(2). }
         .comp Bot : Mid { }",
        "Bot",
        &["foo(2)."]
    )]
    #[case::may_replace_with_nothing(
        ".comp Base { .decl Foo(x: number) overridable  Foo(1). }
         .comp Sub : Base { .override Foo }",
        "Sub",
        &[]
    )]
    #[case::may_be_written_twice(
        ".comp Base { .decl Foo(x: number) overridable  Foo(1). }
         .comp Sub : Base { .override Foo .override Foo  Foo(10). }",
        "Sub",
        &["foo(10)."]
    )]
    fn flatten_applies_an_override(
        #[case] source: &str,
        #[case] name: &str,
        #[case] expected: &[&str],
    ) {
        let items = flattened(source, name, &[], &[]).unwrap();
        let derivations: Vec<String> = rendered(&items)
            .into_iter()
            .filter(|item| !item.starts_with('.'))
            .collect();
        assert_eq!(derivations, expected);
    }

    /// An overridden relation keeps its `.decl`, with its parent's type
    /// argument bound.
    #[test]
    fn flatten_keeps_the_declaration_of_an_overridden_relation() {
        let source = "
            .comp Base<T> { .decl Foo(x: T) overridable  Foo(0). }
            .comp Sub<T> : Base<T> { .override Foo  Foo(42). }
        ";
        let items = flattened(source, "Sub", &[("T", "number")], &[]).unwrap();
        assert_eq!(rendered(&items), [".decl Foo(number)", "foo(42)."]);
    }

    /// A local `.decl Foo` would shadow the inherited target, making the
    /// override ambiguous.
    #[test]
    fn flatten_rejects_an_override_of_a_relation_the_component_declares() {
        let source = "
            .comp Base { .decl Foo(x: number) overridable }
            .comp Sub : Base { .override Foo .decl Foo(x: number) }
        ";
        assert_err!(
            flattened(source, "Sub", &[], &[]),
            ParseError::OverrideRedeclaresRelation { name, .. } if name == "Foo"
        );
    }

    #[test]
    fn flatten_rejects_an_override_of_a_relation_it_does_not_inherit() {
        let source = ".comp Base { } .comp Sub : Base { .override Foo }";
        assert_err!(
            flattened(source, "Sub", &[], &[]),
            ParseError::OverrideUnknownRelation { name, .. } if name == "Foo"
        );
    }

    #[test]
    fn flatten_rejects_an_override_of_a_relation_not_overridable() {
        let source = "
            .comp Base { .decl Foo(x: number) }
            .comp Sub : Base { .override Foo }
        ";
        assert_err!(
            flattened(source, "Sub", &[], &[]),
            ParseError::OverrideOfNonOverridable { name, .. } if name == "Foo"
        );
    }
}
