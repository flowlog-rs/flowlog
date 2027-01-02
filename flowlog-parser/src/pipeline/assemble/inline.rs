//! Component expansion: [`expand`] turns one `.init` into the plain items
//! it stands for, with inheritance spliced and every name qualified by its
//! instance.
//!
//! - `inherit`: the body of a component with those it inherits, each type
//!   name in it resolved.
//! - `scope`: what a name written in that body refers to.

mod inherit;
mod scope;

use std::collections::HashMap;
use std::collections::HashSet;

use flowlog_common::MAX_INSTANTIATION_DEPTH;

use self::inherit::find_component;
use self::inherit::flatten;
use self::inherit::lineage;
use self::scope::Scope;
use self::scope::qualify;
use self::scope::resolve_qualified;
use self::scope::rewrite_rule;
use crate::Item;
use crate::declaration::CompDecl;
use crate::declaration::InitDecl;
use crate::declaration::TypeDeclKind;
use crate::error::ParseError;

// =============================================================================
// Instance expansion
// =============================================================================

/// Expands a top-level `.init` into the items of its instance and of every
/// instance nested in it: `.type`s, `.decl`s, rules, facts, and directives,
/// each named as a top-level item would name it. No `.init`, `.comp`, or
/// `.override` is left.
///
/// A `.type` precedes every item of its instance that may refer to it, and
/// attribute types are named but not looked up.
///
/// `instances` maps each top-level instance's lowercased name to the name
/// written, so siblings see each other whatever their order. A `.comp`
/// nested in the component joins `components` under its instance's prefix.
///
/// Errors if the instance or one nested in it names an unknown component
/// or gives it the wrong number of type arguments, if a component
/// instantiates itself without end, if instances nest more than
/// [`MAX_INSTANTIATION_DEPTH`] deep, if a component inherits from itself
/// or misuses `.override`, or if a rule or directive refers to a relation
/// through a name that is no instance.
pub(super) fn expand(
    init: InitDecl,
    components: &mut HashMap<String, CompDecl>,
    instances: &HashMap<String, String>,
) -> Result<Vec<Item>, ParseError> {
    // The top level: it has no name, no parameters, and no members an
    // instance could reach unqualified, only its instances.
    let (no_env, no_names, no_decls) = (HashMap::new(), HashSet::new(), HashMap::new());
    let top_level = Scope {
        env: &no_env,
        prefix: "",
        instance: "",
        local_decls: &no_names,
        local_types: &no_names,
        nested_inits: &no_names,
        enclosing_instances: instances,
        enclosing_decls: &no_decls,
    };
    let mut items = Vec::new();
    expand_instance(&top_level, init, components, &mut Vec::new(), &mut items)?;
    Ok(items)
}

/// Expands an instance written in the scope `parent`, appending its items
/// to `items`. `path` holds the `.init`s this one is nested in, the
/// top-level one first.
fn expand_instance(
    parent: &Scope<'_>,
    init: InitDecl,
    components: &mut HashMap<String, CompDecl>,
    path: &mut Vec<InitDecl>,
    items: &mut Vec<Item>,
) -> Result<(), ParseError> {
    let root = path.first().map_or(init.span, |top| top.span);
    // What an instance nests follows from its component and its type
    // arguments as written. One that repeats an instance it is nested in
    // therefore nests itself again, without end.
    let repeats = |outer: &InitDecl| outer.comp == init.comp && outer.args == init.args;
    if path.iter().any(repeats) {
        return Err(ParseError::CircularInstantiation {
            span: init.span,
            root,
            name: init.comp,
        });
    }
    if path.len() >= MAX_INSTANTIATION_DEPTH {
        return Err(ParseError::InstantiationTooDeep {
            span: init.span,
            root,
            name: init.comp,
        });
    }
    path.push(init.clone());
    let prefix = qualify(parent.prefix, &init.instance);
    let comp = find_component(components, &init.comp, init.args.len(), init.span)?.clone();
    let env: HashMap<String, String> = comp.type_params.iter().cloned().zip(init.args).collect();

    // Hoist the names every component in the lineage declares, so that a
    // reference in the body can precede the declaration it names.
    let mut local_decls = HashSet::new();
    let mut local_types = HashSet::new();
    let mut nested_inits = HashSet::new();
    let mut nested_comps = Vec::new();
    let ancestors = lineage(&comp, components)?;
    let members = ancestors.iter().flat_map(|ancestor| &ancestor.body);
    for item in members {
        match item {
            Item::Decl(relation) => {
                local_decls.insert(relation.name().to_string());
            }
            Item::Type(decl) => {
                // A variant is named without its type, so each instance
                // would declare the same variants again. Qualifying a
                // variant by its instance, as Souffle's `$c.Variant()`
                // does, is not built yet.
                if matches!(decl.kind(), TypeDeclKind::Adt(_)) {
                    return Err(ParseError::AdtInComponent {
                        span: decl.span(),
                        name: decl.name().to_string(),
                    });
                }
                local_types.insert(decl.name().to_lowercase());
            }
            Item::Init(nested) => {
                nested_inits.insert(nested.instance.to_lowercase());
            }
            Item::Comp(nested) => nested_comps.push(CompDecl {
                name: qualify(&prefix, &nested.name),
                ..nested.clone()
            }),
            Item::Rule(_)
            | Item::Fact(_)
            | Item::Input(_)
            | Item::Output(_)
            | Item::Printsize(_)
            | Item::ExternFn(_)
            | Item::ExternSemilattice(_)
            | Item::Override(_) => {}
        }
    }

    // The enclosing names this instance sees are its parent's, shadowed by
    // the parent's own members.
    let mut enclosing_instances = parent.enclosing_instances.clone();
    for name in parent.nested_inits {
        enclosing_instances.insert(name.clone(), qualify(parent.prefix, name));
    }
    let mut enclosing_decls = parent.enclosing_decls.clone();
    for name in parent.local_decls {
        enclosing_decls.insert(name.clone(), qualify(parent.prefix, name));
    }

    let scope = Scope {
        env: &env,
        prefix: &prefix,
        instance: &init.instance,
        local_decls: &local_decls,
        local_types: &local_types,
        nested_inits: &nested_inits,
        enclosing_instances: &enclosing_instances,
        enclosing_decls: &enclosing_decls,
    };
    let body = flatten(&comp, &scope, components)?;

    // A component nested in the body is a component of this instance,
    // which a type argument can name through the instance.
    for nested in nested_comps {
        components.insert(nested.name.clone(), nested);
    }

    // Nested instances and member types come before the items that may
    // name their types. Alias parents still follow declaration order.
    for item in &body {
        if let Item::Init(nested) = item {
            expand_instance(&scope, nested.clone(), components, path, items)?;
        }
    }
    path.pop();
    for item in &body {
        if let Item::Type(decl) = item {
            let mut decl = decl.clone();
            decl.set_name(qualify(&prefix, decl.name()));
            items.push(Item::Type(decl));
        }
    }
    qualify_members(body, &scope, items)
}

/// Appends a body's relations, rules, facts, and directives, qualifying
/// each relation they declare or name. Type names are already resolved.
fn qualify_members(
    body: Vec<Item>,
    scope: &Scope<'_>,
    items: &mut Vec<Item>,
) -> Result<(), ParseError> {
    for item in body {
        match item {
            Item::Decl(mut relation) => {
                relation.set_raw_name(qualify(scope.prefix, relation.raw_name()));
                items.push(Item::Decl(relation));
            }
            Item::Rule(mut rule) => {
                rewrite_rule(&mut rule, scope)?;
                items.push(Item::Rule(rule));
            }
            Item::Fact(mut fact) => {
                rewrite_rule(&mut fact, scope)?;
                items.push(Item::Fact(fact));
            }
            Item::Input(mut directive) => {
                let target = resolve_qualified(
                    directive.raw_name(),
                    directive.span(),
                    scope,
                    /* strict */ true,
                )?;
                directive.set_relation_name(target);
                items.push(Item::Input(directive));
            }
            Item::Output(mut directive) => {
                let target = resolve_qualified(
                    directive.raw_name(),
                    directive.span(),
                    scope,
                    /* strict */ true,
                )?;
                directive.set_relation_name(target);
                items.push(Item::Output(directive));
            }
            Item::Printsize(mut directive) => {
                let target = resolve_qualified(
                    directive.raw_name(),
                    directive.span(),
                    scope,
                    /* strict */ true,
                )?;
                directive.set_relation_name(target);
                items.push(Item::Printsize(directive));
            }
            Item::Type(_)
            | Item::ExternFn(_)
            | Item::ExternSemilattice(_)
            | Item::Init(_)
            | Item::Comp(_)
            | Item::Override(_) => {}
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
    use crate::DataType;
    use crate::Program;
    use crate::Semilattice;
    use crate::assert_err;
    use crate::declaration::Relation;
    use crate::test_harness::assembled;

    // These tests parse a whole program and inspect what assembly makes of
    // its instances. A relation of an instance is found by its canonical
    // name, in which the `.` after the instance is `\u{b7}` (U+00B7).

    fn find_relation<'a>(program: &'a Program, name: &str) -> &'a Relation {
        program
            .relations()
            .iter()
            .find(|r| r.name() == name)
            .unwrap_or_else(|| panic!("relation `{name}` not found"))
    }

    /// A `.comp` nested in a component is a component of each instance,
    /// which a type argument can name.
    #[test]
    fn a_nested_component_is_named_through_its_instance() {
        let src = "
            .comp Outer { .comp Inner { .decl R(x: number) .output R } }
            .comp Wrapper<C> { .init c = C }
            .init o = Outer
            .init w = Wrapper<o.Inner>
        ";
        let program = assembled(src).expect("assembles");
        assert_eq!(
            find_relation(&program, "w\u{b7}c\u{b7}r").data_type(),
            vec![DataType::Int32]
        );
    }

    /// A chain of `depth` components, each instantiating the next, and an
    /// `.init` of the first.
    fn nested(depth: usize) -> String {
        let mut src = String::new();
        for level in 1..depth {
            src.push_str(&format!(
                ".comp C{level} {{ .init next = C{} }}\n",
                level + 1
            ));
        }
        src.push_str(&format!(
            ".comp C{depth} {{ .decl R(x: number) .output R }}\n"
        ));
        src.push_str(".init c = C1\n");
        src
    }

    #[test]
    fn instances_may_nest_up_to_the_limit() {
        assembled(&nested(100)).expect("assembles");
    }

    #[test]
    fn instances_nested_past_the_limit_are_rejected() {
        assert_err!(
            assembled(&nested(101)),
            ParseError::InstantiationTooDeep { .. }
        );
    }

    /// The `.init` that closes the cycle sits in a component's body, which
    /// every instance shares, so the error also carries the top-level
    /// `.init` the expansion started from. The `.init` the cycle repeats,
    /// `.init l = Loop` at byte 47, is a different one here.
    #[test]
    fn a_circular_instantiation_names_the_top_level_init_it_came_from() {
        let src = ".comp Loop { .init next = Loop }\n.comp Outer { .init l = Loop }\n\
                   .init a = Outer\n.init b = Outer";
        let Err(ParseError::CircularInstantiation { span, root, .. }) = assembled(src) else {
            panic!("`Loop` instantiates itself");
        };
        // Byte offsets at which `.init next = Loop` and `.init a = Outer`
        // start.
        assert_eq!((span.start(), root.start()), (13, 64));
    }

    /// A component that instantiates itself with the arguments it was
    /// given would expand without end, however it comes back to itself.
    // Cases: the components, the `.init` that starts the expansion.
    #[rstest]
    #[case::directly(".comp Loop { .init next = Loop }", ".init l = Loop")]
    #[case::through_another_component(
        ".comp A { .init b = B } .comp B { .init a = A }",
        ".init a = A"
    )]
    #[case::through_an_inherited_init(
        ".comp B<T> { .init next = C<T> } .comp C<X> : B<Mine> { .type Mine = X }",
        ".init c = C<number>"
    )]
    fn a_component_that_instantiates_itself_is_rejected(#[case] comps: &str, #[case] init: &str) {
        assert_err!(
            assembled(&format!("{comps}\n{init}")),
            ParseError::CircularInstantiation { .. }
        );
    }

    /// A component may instantiate itself when that comes to an end: `w`
    /// is a `W<W, Leaf>`, `w.c` a `W<Leaf, Leaf>`, and `w.c.c` a `Leaf`.
    #[test]
    fn a_component_instantiating_itself_to_an_end_is_accepted() {
        let src = "
            .comp Leaf<A, B> { .decl R(x: number) .output R }
            .comp W<C, D> { .init c = C<D, D> }
            .init w = W<W, Leaf>
        ";
        let program = assembled(src).expect("assembles");
        assert_eq!(
            find_relation(&program, "w\u{b7}c\u{b7}c\u{b7}r").data_type(),
            vec![DataType::Int32]
        );
    }

    /// The inliner rewrites dotted instance names (`c.R` -> `c\u{b7}R`) on
    /// `name` for Rust ident safety, but leaves `raw_name` carrying the
    /// original literal-dot form: that's what the I/O sinks use for
    /// Souffle-style filenames (`c.R.csv`, not `c\u{b7}R.csv`).
    #[test]
    fn inlined_relation_raw_name_keeps_literal_dot() {
        let src = "
            .comp C {
              .decl R(x: symbol)
              .decl S(x: symbol)
              R(x) :- S(x).
              .output R
            }
            .init c = C
        ";
        let program = assembled(src).expect("assembles");
        let r = find_relation(&program, "c\u{b7}r");
        assert_eq!(r.name(), "c\u{b7}r");
        assert_eq!(r.raw_name(), "c.R");
    }

    /// An attribute typed `instance.Member` resolves even when the nested
    /// `.init` that supplies `Member` is declared *after* the `.decl` in the
    /// comp body: attribute-type resolution is independent of textual order.
    #[test]
    fn member_type_resolves_when_nested_init_follows_decl() {
        let src = "
            .type Value = symbol
            .comp Cfg { .type Context = symbol }
            .comp Analysis<Configuration> {
              .decl RunningThread(ctx:configuration.Context, v:Value)
              .output RunningThread
              .init configuration = Configuration
            }
            .init mainAnalysis = Analysis<Cfg>
        ";
        let program = assembled(src).expect("assembles");
        let r = find_relation(&program, "mainanalysis\u{b7}runningthread");
        assert_eq!(r.data_type(), vec![DataType::String, DataType::String]);
    }

    /// A base component declares relations over `configuration.Member` where
    /// `configuration` is the eventual instance of that component itself (no
    /// local `.init`), and the member `.type` is supplied by a concrete
    /// subtype. When the outermost `.init` binds the subtype, the member
    /// resolves to the subtype's `.type`.
    #[test]
    fn self_referential_member_type_from_concrete_subtype() {
        let src = "
            .type Value = symbol
            .type Invo = symbol
            .comp AbstractConfiguration {
              .decl ContextRequest(ctx:configuration.Context, invo:Invo)
            }
            .comp Analysis<Configuration> {
              .init configuration = Configuration
              .decl RunningThread(ctx:configuration.Context, v:Value)
              .output RunningThread
            }
            .comp ConcreteConfiguration : AbstractConfiguration {
              .type Context = symbol
            }
            .init mainAnalysis = Analysis<ConcreteConfiguration>
        ";
        let program = assembled(src).expect("assembles");
        let req = find_relation(
            &program,
            "mainanalysis\u{b7}configuration\u{b7}contextrequest",
        );
        assert_eq!(req.data_type(), vec![DataType::String, DataType::String]);
        let thread = find_relation(&program, "mainanalysis\u{b7}runningthread");
        assert_eq!(thread.data_type(), vec![DataType::String, DataType::String]);
    }

    /// A component-local `.type` alias used as a *bare* (unqualified) attribute
    /// type within the same component resolves against the instance-local alias
    /// table, matching top-level `.type` alias behaviour.
    #[test]
    fn comp_local_type_alias_resolves_as_attr_type() {
        let src = "
            .comp C {
              .type MethodType = symbol
              .decl R(mt:MethodType, i:number)
              .output R
            }
            .init c = C
        ";
        let program = assembled(src).expect("assembles");
        let r = find_relation(&program, "c\u{b7}r");
        assert_eq!(r.data_type(), vec![DataType::String, DataType::Int32]);
    }

    /// Each instance would declare the type's variants again, and a
    /// variant is named without its type.
    #[test]
    fn an_adt_declared_in_an_instantiated_component_is_rejected() {
        let src = "
            .comp C {
              .type Sign = Neg {} | Pos {}
              .decl R(s: Sign)
              .output R
            }
            .init c = C
        ";
        assert_err!(
            assembled(src),
            ParseError::AdtInComponent { name, .. } if name == "Sign"
        );
    }

    /// A component no `.init` names is not expanded, so its body declares
    /// nothing, whatever it holds.
    #[test]
    fn an_adt_declared_in_a_component_never_instantiated_is_not_reached() {
        let src = "
            .comp C { .type Sign = Neg {} | Pos {} }
            .decl R(x: number)
            .output R
        ";
        let program = assembled(src).expect("assembles");
        assert_eq!(program.type_registry.variant_adt("Neg"), None);
    }

    /// A *bare* member type declared by a concrete subtype resolves in an
    /// inherited base-component `.decl`. Inheritance flattens the base body and
    /// the subtype's `.type` into one comp body, so the subtype's alias is
    /// local: the same mechanism as a plain component-local alias.
    #[test]
    fn bare_member_type_from_concrete_subtype_resolves() {
        let src = "
            .type Invo = symbol
            .comp AbstractConfiguration {
              .decl ContextRequest(ctx:Context, invo:Invo)
              .output ContextRequest
            }
            .comp ConcreteConfiguration : AbstractConfiguration {
              .type Context = symbol
            }
            .init c = ConcreteConfiguration
        ";
        let program = assembled(src).expect("assembles");
        let r = find_relation(&program, "c\u{b7}contextrequest");
        assert_eq!(r.data_type(), vec![DataType::String, DataType::String]);
    }

    /// A relation a component declares does not take over a type's name
    /// there: `City` in a type position still names the type declared
    /// outside, whichever kind of type reference it is.
    // Cases: the component's declarations of `P`.
    #[rstest]
    #[case::attribute(".decl P(x: City)")]
    #[case::alias(".type Place = City  .decl P(x: Place)")]
    #[case::subtype(".type Capital <: City  .decl P(x: Capital)")]
    #[case::union_member(".type Place = City | Town  .decl P(x: Place)")]
    fn a_local_relation_does_not_shadow_a_type(#[case] declarations: &str) {
        let src = format!(
            "
            .type City <: symbol
            .type Town <: symbol
            .comp C {{ .decl City(x: number)  {declarations}  .output P }}
            .init c = C
            "
        );
        let program = assembled(&src).expect("assembles");
        assert_eq!(
            find_relation(&program, "c\u{b7}p").data_type(),
            vec![DataType::String]
        );
        assert_eq!(
            find_relation(&program, "c\u{b7}city").data_type(),
            vec![DataType::Int32]
        );
    }

    /// A parent's type argument reaches the members of a union the parent
    /// declares, as it reaches an alias's parent type.
    #[test]
    fn a_parents_type_argument_binds_a_union_member() {
        let src = "
            .type City <: symbol
            .type Town <: symbol
            .comp Base<T> { .type Place = T | Town  .decl P(x: Place) }
            .comp Derived : Base<City> { .decl D(x: number) .output D }
            .init d = Derived
        ";
        let program = assembled(src).expect("assembles");
        assert_eq!(
            find_relation(&program, "d\u{b7}p").data_type(),
            vec![DataType::String]
        );
    }

    /// A rule inside one component may reference a relation of a *sibling*
    /// instance declared in the enclosing (global) scope: `basic.SubtypeOf`
    /// inside `main`'s body resolves to the global `basic\u{b7}subtypeof`.
    #[test]
    fn sibling_instance_relation_ref_resolves() {
        let src = "
            .comp Lib { .decl SubtypeOf(a:symbol, b:symbol) }
            .init basic = Lib
            .comp Analysis {
              .decl R(x:symbol)
              .output R
              R(x) :- basic.SubtypeOf(x, _).
            }
            .init main = Analysis
        ";
        let program = assembled(src).expect("assembles");
        let rule = program
            .rules()
            .iter()
            .find(|r| r.head().name() == "main\u{b7}r")
            .expect("main\u{b7}r rule");
        let body: Vec<&str> = rule.rhs().iter().map(|p| p.name()).collect();
        assert!(
            body.contains(&"basic\u{b7}subtypeof"),
            "sibling ref should resolve to basic\u{b7}subtypeof, got {body:?}"
        );
    }

    /// A directive inside a component may target a relation declared at
    /// top level: a bare name no enclosing instance declares stays as
    /// written.
    #[test]
    fn comp_directive_targets_global_relation() {
        let src = "
            .decl G(x:symbol)
            G(\"a\").
            .comp C {
              .decl L(x:symbol)
              L(x) :- G(x).
              .output G(IO=\"file\",filename=\"G.csv\",delimiter=\"\\t\")
            }
            .init c = C
        ";
        let program = assembled(src).expect("assembles");
        let g = find_relation(&program, "g");
        assert!(
            g.has_output(),
            ".output of a global relation from inside a comp should apply"
        );
    }

    /// `.plan` inside a `.comp` body permutes the rule's positive atoms at parse
    /// time, so the inlined / prefixed rule reaches the planner already in hint
    /// order, and `plan_pinned` survives inlining.
    #[test]
    fn plan_inside_comp_body() {
        let src = "
            .comp C {
              .decl A(x: number)
              .decl B(x: number)
              .decl D(x: number)
              .decl H(x: number)
              H(X) :- A(X), B(X), D(X).
              .plan (3, 1, 2)
            }
            .init c = C
            .output c.H
        ";
        let program = assembled(src).expect("assembles");
        let rule = program
            .rules()
            .iter()
            .find(|r| r.head().name() == "c\u{b7}h")
            .expect("instantiated H rule");
        let names: Vec<&str> = rule.rhs().iter().map(|p| p.name()).collect();
        assert_eq!(names, vec!["c\u{b7}d", "c\u{b7}a", "c\u{b7}b"]);
        assert!(rule.plan_pinned(), "plan_pinned should survive inlining");
    }

    /// A component's declaration keeps its semilattice column through inlining.
    #[test]
    fn a_component_semilattice_survives_inlining() {
        let src = "
            .comp C {
              .decl D(n: number, d: min<number>)
              .output D
            }
            .init c = C
        ";
        let program = assembled(src).expect("assembles");
        let relation = program
            .relations()
            .iter()
            .find(|r| r.raw_name() == "c.D")
            .expect("the component relation is declared");
        assert_eq!(relation.semilattice(), Some((1, &Semilattice::Min)));
    }

    /// A component's declaration keeps its choice domain through inlining.
    #[test]
    fn a_component_choice_domain_survives_inlining() {
        let src = "
            .comp C {
              .decl T(u: number, v: number) choice-domain v
              .output T
            }
            .init c = C
        ";
        let program = assembled(src).expect("assembles");
        let relation = program
            .relations()
            .iter()
            .find(|r| r.raw_name() == "c.T")
            .expect("the component relation is declared");
        assert_eq!(relation.choice_domain(), Some(&[1][..]));
    }
}
