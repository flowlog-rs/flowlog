//! Component expansion, inheritance, and scoped name resolution. Member types
//! register under instance-qualified names in the shared [`TypeRegistry`].

use std::collections::HashMap;
use std::collections::HashSet;

use flowlog_common::Span;

use super::Assembler;
use crate::Node;
use crate::Rule;
use crate::ast::FlowLogRule;
use crate::declaration::Attribute;
use crate::declaration::CompDecl;
use crate::declaration::InitDecl;
use crate::declaration::InputDirective;
use crate::declaration::OutputDirective;
use crate::declaration::PrintSizeDirective;
use crate::declaration::RawAttribute;
use crate::declaration::RawItem;
use crate::declaration::RawRelation;
use crate::declaration::RawTypeOp;
use crate::declaration::Relation;
use crate::declaration::SuperRef;
use crate::error::ParseError;
use crate::types::TypeRegistry;

/// Names and type parameters visible while resolving one component body.
#[derive(Debug)]
struct Scope<'a> {
    env: &'a HashMap<String, String>,
    prefix: &'a str,
    /// A dotted type beginning with this name refers to this instance itself.
    instance: &'a str,
    local_decls: &'a HashSet<String>,
    /// Bare type names in this set resolve under the instance prefix.
    local_types: &'a HashSet<String>,
    nested_inits: &'a HashSet<String>,
    /// Lowercase instance names mapped to absolute prefixes. Nested instances
    /// shadow these names when resolving a dotted reference.
    enclosing_instances: &'a HashMap<String, String>,
    /// Lowercase relation names mapped to qualified names in enclosing scopes.
    /// Bare references fall back here when no local declaration exists.
    enclosing_decls: &'a HashMap<String, String>,
}

impl Assembler {
    /// Expands rules and component instances in source order.
    /// Requires all top-level component definitions to have been collected.
    pub(super) fn expand(&mut self, root: Node<'_>) -> Result<(), ParseError> {
        // Sibling instances are visible regardless of their declaration order.
        let mut global_instances = HashMap::new();
        for node in root.clone().children() {
            if node.rule() == Rule::init_decl {
                let name = node
                    .children()
                    .require(Rule::identifier)?
                    .text()
                    .to_string();
                global_instances.insert(name.to_lowercase(), name);
            }
        }

        for node in root.children() {
            if node.rule() == Rule::rule {
                let (pair, file) = node.into_parts();
                self.rules
                    .extend(FlowLogRule::expand_from_parsed_rule(pair, file)?);
            } else if node.rule() == Rule::init_decl {
                let init = InitDecl::from_parsed_rule(node)?;
                // Local directives see only this instance's subtree. References
                // to other instances are deferred until all declarations exist.
                let first_relation = self.relations.len();
                self.inline_instance("", &global_instances, &HashMap::new(), init, first_relation)?;
            }
        }
        Ok(())
    }

    /// Expands an instance under its enclosing scope. `first_relation` marks
    /// the top-level instance's relations and stays fixed in recursion.
    fn inline_instance(
        &mut self,
        parent_prefix: &str,
        enclosing: &HashMap<String, String>,
        enclosing_decls: &HashMap<String, String>,
        init: InitDecl,
        first_relation: usize,
    ) -> Result<(), ParseError> {
        let prefix = qualify(parent_prefix, &init.instance);
        let instance = init.instance;

        let comp = self.components.get(&init.comp).cloned().ok_or_else(|| {
            ParseError::UnknownComponent {
                span: init.span,
                name: init.comp.clone(),
            }
        })?;

        if comp.type_params.len() != init.args.len() {
            return Err(ParseError::ComponentArityMismatch {
                span: init.span,
                name: init.comp,
                expected: comp.type_params.len(),
                found: init.args.len(),
            });
        }

        let env: HashMap<String, String> =
            comp.type_params.iter().cloned().zip(init.args).collect();

        let mut inheritance_stack = HashSet::new();
        let body = resolve_inheritance(&comp, &env, &self.components, &mut inheritance_stack)?;

        // Hoist names so references within the body can precede declarations.
        let mut local_decls = HashSet::new();
        let mut local_types = HashSet::new();
        let mut nested_inits = HashSet::new();
        for item in &body {
            match item {
                RawItem::Decl(r) => {
                    local_decls.insert(r.name.to_lowercase());
                }
                RawItem::TypeAlias { name, .. } => {
                    local_types.insert(name.to_lowercase());
                }
                RawItem::Init(j) => {
                    nested_inits.insert(j.instance.to_lowercase());
                }
                RawItem::Comp(nested) => {
                    let mangled = qualify(&prefix, &nested.name);
                    self.components.insert(
                        mangled.clone(),
                        CompDecl {
                            name: mangled,
                            ..nested.clone()
                        },
                    );
                }
                RawItem::Rule(_)
                | RawItem::Fact(_)
                | RawItem::Input { .. }
                | RawItem::Output { .. }
                | RawItem::Printsize { .. }
                | RawItem::Override { .. } => {}
            }
        }

        let scope = Scope {
            env: &env,
            prefix: &prefix,
            instance: &instance,
            local_decls: &local_decls,
            local_types: &local_types,
            nested_inits: &nested_inits,
            enclosing_instances: enclosing,
            enclosing_decls,
        };

        // This body's names shadow the enclosing names inherited by children.
        let mut child_enclosing = enclosing.clone();
        for name in &nested_inits {
            child_enclosing.insert(name.clone(), qualify(&prefix, name));
        }

        let mut child_enclosing_decls = enclosing_decls.clone();
        for name in &local_decls {
            child_enclosing_decls.insert(name.clone(), qualify(&prefix, name));
        }

        // Register nested instances and member types before resolving attribute
        // types. Alias parents still follow declaration order.
        self.collect_instance(
            &body,
            &scope,
            &child_enclosing,
            &child_enclosing_decls,
            first_relation,
        )?;
        self.resolve_instance(body, &scope, first_relation)?;

        Ok(())
    }

    /// Registers nested instances and local types before attribute resolution.
    fn collect_instance(
        &mut self,
        body: &[RawItem],
        scope: &Scope<'_>,
        child_enclosing: &HashMap<String, String>,
        child_enclosing_decls: &HashMap<String, String>,
        first_relation: usize,
    ) -> Result<(), ParseError> {
        for item in body {
            if let RawItem::Init(nested) = item {
                self.inline_instance(
                    scope.prefix,
                    child_enclosing,
                    child_enclosing_decls,
                    resolve_init(nested.clone(), scope.env),
                    first_relation,
                )?;
            }
        }
        for item in body {
            if let RawItem::TypeAlias {
                name,
                op,
                parent,
                span,
            } = item
            {
                let prefixed = qualify(scope.prefix, name);
                match op {
                    RawTypeOp::Alias => {
                        let resolved = resolve_qualified(parent, *span, scope, false)?;
                        self.type_registry
                            .register_alias(&prefixed, &resolved, *span)?;
                    }
                    RawTypeOp::Subtype => {
                        let resolved = resolve_qualified(parent, *span, scope, false)?;
                        self.type_registry
                            .register_subtype(&prefixed, &resolved, *span)?;
                    }
                    RawTypeOp::Tuple(fields) => {
                        let resolved_fields = fields
                            .iter()
                            .map(|(fname, ftype)| {
                                Ok::<_, ParseError>((
                                    fname.clone(),
                                    resolve_qualified(ftype, *span, scope, false)?,
                                ))
                            })
                            .collect::<Result<Vec<_>, _>>()?;
                        self.type_registry
                            .register_tuple(&prefixed, &resolved_fields, *span)?;
                    }
                    RawTypeOp::Union(members) => {
                        let resolved_members: Vec<String> = members
                            .iter()
                            .map(|member| resolve_qualified(member, *span, scope, false))
                            .collect::<Result<_, _>>()?;
                        self.type_registry
                            .register_union(&prefixed, &resolved_members, *span)?;
                    }
                };
            }
        }
        Ok(())
    }

    /// Resolves relations and references against the registered member types.
    /// Directives outside the top-level instance's subtree remain deferred.
    fn resolve_instance(
        &mut self,
        body: Vec<RawItem>,
        scope: &Scope<'_>,
        first_relation: usize,
    ) -> Result<(), ParseError> {
        for item in &body {
            if let RawItem::Decl(raw) = item {
                let prefixed = qualify(scope.prefix, &raw.name);
                let attrs = resolve_attributes(&raw.attrs, raw.span, scope, &self.type_registry)?;
                self.relations.push(Relation::from_components(
                    &prefixed,
                    attrs,
                    raw.mutability,
                    raw.choice_domain.clone(),
                    raw.span,
                ));
            }
        }

        for item in body {
            match item {
                RawItem::Rule(mut rule) => {
                    rewrite_rule(&mut rule, scope)?;
                    self.rules.push(rule);
                }
                RawItem::Fact(mut fact) => {
                    rewrite_rule(&mut fact, scope)?;
                    self.raw_facts.push(fact);
                }
                // Defer directives outside this subtree until every top-level
                // and component relation has been declared.
                RawItem::Input { name, params, span } => {
                    let lc = resolve_qualified(&name, span, scope, true)?.to_lowercase();
                    match self.relations[first_relation..]
                        .iter_mut()
                        .find(|r| r.name() == lc)
                    {
                        Some(rel) => rel.set_input(&params, span)?,
                        None => self
                            .input_directives
                            .push(InputDirective::new(lc, params, span)),
                    }
                }
                RawItem::Output { name, params, span } => {
                    let lc = resolve_qualified(&name, span, scope, true)?.to_lowercase();
                    match self.relations[first_relation..]
                        .iter_mut()
                        .find(|r| r.name() == lc)
                    {
                        Some(rel) => rel.set_output(&params, span)?,
                        None => self
                            .output_directives
                            .push(OutputDirective::new(lc, params, span)),
                    }
                }
                RawItem::Printsize { name, span } => {
                    let lc = resolve_qualified(&name, span, scope, true)?.to_lowercase();
                    match self.relations[first_relation..]
                        .iter_mut()
                        .find(|r| r.name() == lc)
                    {
                        Some(rel) => rel.set_printsize(true),
                        None => self
                            .printsize_directives
                            .push(PrintSizeDirective::new(lc, span)),
                    }
                }
                RawItem::Decl(_)
                | RawItem::TypeAlias { .. }
                | RawItem::Init(_)
                | RawItem::Comp(_)
                | RawItem::Override { .. } => {}
            }
        }
        Ok(())
    }
}

/// Resolve a `.decl`'s attribute list against the current scope: each
/// attribute's type string is substituted through `env`/prefix/locals
/// and looked up in the registry to obtain a `TypeId` + primitive.
fn resolve_attributes(
    attrs: &[RawAttribute],
    span: Span,
    scope: &Scope<'_>,
    registry: &TypeRegistry,
) -> Result<Vec<Attribute>, ParseError> {
    attrs
        .iter()
        .map(|attr| {
            let resolved = resolve_qualified(&attr.type_name, span, scope, false)?;
            let tid =
                registry
                    .lookup(&resolved)
                    .ok_or_else(|| ParseError::UnknownAttributeType {
                        span,
                        name: resolved.clone(),
                    })?;
            // Recursive tuples were rejected at registration, so this erases to
            // a finite fixed tuple.
            Ok(Attribute::new(
                attr.name.clone(),
                registry.root_primitive(tid),
                tid,
                attr.lattice,
            ))
        })
        .collect()
}

/// Substitute `env` into a nested `.init`'s comp name and type args so
/// that outer type-params propagate through to the recursive call.
fn resolve_init(init: InitDecl, env: &HashMap<String, String>) -> InitDecl {
    InitDecl {
        instance: init.instance,
        comp: apply_type_env(env, &init.comp),
        args: init.args.iter().map(|a| apply_type_env(env, a)).collect(),
        span: init.span,
    }
}

// =============================================================================
// Inheritance
// =============================================================================

fn resolve_inheritance(
    comp: &CompDecl,
    env: &HashMap<String, String>,
    comps: &HashMap<String, CompDecl>,
    stack: &mut HashSet<String>,
) -> Result<Vec<RawItem>, ParseError> {
    if !stack.insert(comp.name.clone()) {
        return Err(ParseError::CircularInheritance {
            span: comp.span,
            name: comp.name.clone(),
        });
    }

    // Parents splice in the order written, so a later parent's rules
    // follow an earlier one's exactly as if the bodies were concatenated.
    let mut inherited = Vec::new();
    for super_ref in &comp.supertypes {
        let SuperRef {
            name: super_name,
            args: super_args,
            span: super_span,
        } = super_ref;
        let super_comp = comps
            .get(super_name)
            .ok_or_else(|| ParseError::UnknownComponent {
                span: *super_span,
                name: super_name.clone(),
            })?;
        if super_comp.type_params.len() != super_args.len() {
            return Err(ParseError::ComponentArityMismatch {
                span: *super_span,
                name: super_name.clone(),
                expected: super_comp.type_params.len(),
                found: super_args.len(),
            });
        }
        let resolved_args: Vec<String> =
            super_args.iter().map(|a| apply_type_env(env, a)).collect();
        let super_env: HashMap<String, String> = super_comp
            .type_params
            .iter()
            .cloned()
            .zip(resolved_args)
            .collect();
        for item in resolve_inheritance(super_comp, &super_env, comps, stack)? {
            inherited.push(apply_type_env_to_item(item, &super_env));
        }
    }

    let overrides = collect_overrides(&comp.body);
    validate_overrides(&overrides, &inherited, &comp.body)?;

    let mut result = Vec::with_capacity(inherited.len() + comp.body.len());
    for item in inherited {
        if is_overridden_rule_or_fact(&item, &overrides) {
            continue;
        }
        result.push(item);
    }
    // Overrides have served their purpose and must not reach an instance or
    // a component that later inherits this body.
    for item in &comp.body {
        if matches!(item, RawItem::Override { .. }) {
            continue;
        }
        result.push(item.clone());
    }

    stack.remove(&comp.name);
    Ok(result)
}

/// Map of override-target-name -> `(declaration span, raw spelling)`,
/// keyed by the canonical (lowercased) name. Two `.override Foo`
/// directives in the same comp collapse to one entry
/// (Souffle-compatible). The raw spelling is kept for diagnostics.
fn collect_overrides(body: &[RawItem]) -> HashMap<String, (Span, String)> {
    let mut out: HashMap<String, (Span, String)> = HashMap::new();
    for item in body {
        if let RawItem::Override { name, span } = item {
            out.entry(name.to_lowercase())
                .or_insert_with(|| (*span, name.clone()));
        }
    }
    out
}

fn validate_overrides(
    overrides: &HashMap<String, (Span, String)>,
    inherited: &[RawItem],
    own_body: &[RawItem],
) -> Result<(), ParseError> {
    let inherited_decls = decl_map(inherited);
    let own_decls = decl_map(own_body);

    for (name_lc, (span, raw_name)) in overrides {
        // A local `.decl` would shadow the inherited one and make the
        // override target ambiguous: reject.
        if let Some(prior) = own_decls.get(name_lc.as_str()) {
            return Err(ParseError::OverrideRedeclaresRelation {
                span: *span,
                prior: prior.span,
                name: raw_name.clone(),
            });
        }

        let Some(decl) = inherited_decls.get(name_lc.as_str()) else {
            return Err(ParseError::OverrideUnknownRelation {
                span: *span,
                name: raw_name.clone(),
            });
        };
        if !decl.overridable {
            return Err(ParseError::OverrideOfNonOverridable {
                span: *span,
                prior: decl.span,
                name: raw_name.clone(),
            });
        }
    }
    Ok(())
}

/// Index a body's `.decl` items by their canonical (lowercased) name, for
/// O(1) override lookups instead of repeated linear scans with per-comparison
/// `to_lowercase()` allocations.
fn decl_map(items: &[RawItem]) -> HashMap<String, &RawRelation> {
    items
        .iter()
        .filter_map(|item| match item {
            RawItem::Decl(r) => Some((r.name.to_lowercase(), r)),
            RawItem::TypeAlias { .. }
            | RawItem::Rule(_)
            | RawItem::Fact(_)
            | RawItem::Input { .. }
            | RawItem::Output { .. }
            | RawItem::Printsize { .. }
            | RawItem::Init(_)
            | RawItem::Comp(_)
            | RawItem::Override { .. } => None,
        })
        .collect()
}

/// Returns `true` for an inherited rule or fact replaced by an override.
fn is_overridden_rule_or_fact(item: &RawItem, overrides: &HashMap<String, (Span, String)>) -> bool {
    if overrides.is_empty() {
        return false;
    }
    let head_name = match item {
        RawItem::Rule(r) | RawItem::Fact(r) => r.head().name(),
        RawItem::Decl(_)
        | RawItem::TypeAlias { .. }
        | RawItem::Input { .. }
        | RawItem::Output { .. }
        | RawItem::Printsize { .. }
        | RawItem::Init(_)
        | RawItem::Comp(_)
        | RawItem::Override { .. } => return false,
    };
    overrides.contains_key(head_name)
}

/// Apply the type-parameter env to a raw body item at the supertype splice
/// site. Rules, facts, and directives carry no type-name references here;
/// nested comps re-enter the inliner later and bind then.
fn apply_type_env_to_item(item: RawItem, env: &HashMap<String, String>) -> RawItem {
    match item {
        RawItem::Decl(mut r) => {
            for attr in &mut r.attrs {
                attr.type_name = apply_type_env(env, &attr.type_name);
            }
            RawItem::Decl(r)
        }
        RawItem::TypeAlias {
            name,
            op,
            parent,
            span,
        } => RawItem::TypeAlias {
            name,
            op: match op {
                RawTypeOp::Union(members) => RawTypeOp::Union(
                    members
                        .iter()
                        .map(|member| apply_type_env(env, member))
                        .collect(),
                ),
                other @ (RawTypeOp::Alias | RawTypeOp::Subtype | RawTypeOp::Tuple(_)) => other,
            },
            parent: apply_type_env(env, &parent),
            span,
        },
        RawItem::Init(init) => RawItem::Init(resolve_init(init, env)),
        other @ (RawItem::Rule(_)
        | RawItem::Fact(_)
        | RawItem::Input { .. }
        | RawItem::Output { .. }
        | RawItem::Printsize { .. }
        | RawItem::Comp(_)
        | RawItem::Override { .. }) => other,
    }
}

// =============================================================================
// Name & type resolution helpers
// =============================================================================

fn qualify(prefix: &str, name: &str) -> String {
    if prefix.is_empty() {
        name.to_string()
    } else {
        format!("{prefix}.{name}")
    }
}

/// Resolve `s` against the type-parameter env, leaving any name that is not a
/// bound parameter unchanged.
fn apply_type_env(env: &HashMap<String, String>, s: &str) -> String {
    env.get(s).cloned().unwrap_or_else(|| s.to_string())
}

/// Resolve a qualified name against the current scope. One resolver
/// serves both namespaces; `strict` selects which:
///
/// - **types** (`strict = false`): attribute types, alias / `.type`
///   parents. Lenient: an unrecognised name passes through to be
///   resolved later by the global [`TypeRegistry`].
/// - **relations** (`strict = true`): rule heads, body atoms, directive
///   targets. A dotted ref whose head is not a nested-init is rejected
///   with [`ParseError::UnresolvedQualifiedRef`].
///
/// Resolution cases, in precedence order:
/// 1. *(types only)* exact match against a type-param -> bound value
/// 2. dotted, head matches a nested-init -> `prefix.head.rest`
/// 3. dotted, head matches a sibling/enclosing-scope instance ->
///    `that-instance-prefix.rest` (e.g. `basic.SubtypeOf` inside a
///    component instantiated alongside the global `.init basic`)
/// 4. *(types only)* dotted, head matches this instance's own name ->
///    `prefix.rest` (self-reference: the member type is supplied by this
///    instance's own/inherited `.type`s, e.g. `configuration.Context`
///    written inside the component instantiated as `configuration`)
/// 5. *(types only)* dotted, head matches a type-param -> `bound.rest`
/// 6. dotted, none of the above -> pass through (types) / error (relations)
/// 7. single segment matching, for a relation, a local `.decl`, and for
///    a type, a local `.type` declared in this comp -> `prefix.name`.
///    Relations and types are named apart: a local relation does not
///    take over the name of a type declared elsewhere, nor the reverse.
/// 8. *(relations only)* single segment matching a relation declared in an
///    enclosing instance -> that instance's qualified name
/// 9. otherwise -> unchanged, resolved later via the global registry
///
/// Cases 1/4/5 are gated on `!strict` so the relation path resolves a
/// dotted head only via a nested-init (2) or a sibling/enclosing instance
/// (3). The nested-init check (2) precedes the enclosing check (3) so an
/// inner instance shadows an outer one of the same name.
fn resolve_qualified(
    s: &str,
    span: Span,
    scope: &Scope<'_>,
    strict: bool,
) -> Result<String, ParseError> {
    if !strict && let Some(bound) = scope.env.get(s) {
        return Ok(bound.clone());
    }
    if let Some((head, rest)) = s.split_once('.') {
        let head_lc = head.to_lowercase();
        if scope.nested_inits.contains(&head_lc) {
            return Ok(format!("{}.{}.{}", scope.prefix, head, rest));
        }
        if let Some(inst_prefix) = scope.enclosing_instances.get(&head_lc) {
            return Ok(format!("{inst_prefix}.{rest}"));
        }
        if !strict {
            if head.eq_ignore_ascii_case(scope.instance) {
                return Ok(format!("{}.{}", scope.prefix, rest));
            }
            if let Some(bound) = scope.env.get(head) {
                return Ok(format!("{bound}.{rest}"));
            }
            return Ok(s.to_string());
        }
        return Err(ParseError::UnresolvedQualifiedRef {
            span,
            path: s.to_string(),
        });
    }
    let key = s.to_lowercase();
    let local_names = if strict {
        scope.local_decls
    } else {
        scope.local_types
    };
    if local_names.contains(&key) {
        return Ok(qualify(scope.prefix, s));
    }
    // A bare relation reference that isn't local resolves to a relation
    // declared in an enclosing instance, if one exists (Souffle lexical
    // scoping). Types are excluded: they fall through to the registry.
    if strict && let Some(qualified) = scope.enclosing_decls.get(&key) {
        return Ok(qualified.clone());
    }
    Ok(s.to_string())
}

fn rewrite_rule(rule: &mut FlowLogRule, scope: &Scope<'_>) -> Result<(), ParseError> {
    // Resolve on `raw_name()`, not `name()`: `resolve_qualified` reports its
    // input verbatim in `UnresolvedQualifiedRef`, so feeding it the surface
    // spelling makes that diagnostic echo what the user wrote. The result is
    // canonicalized here: as the directive callers also do: so the
    // `!= name()` check compares like with like.
    let head = rule.head_mut();
    let rewritten = resolve_qualified(head.raw_name(), head.span(), scope, true)?.to_lowercase();
    if rewritten != head.name() {
        head.set_name(rewritten);
    }
    for atom in rule.body_atoms_mut() {
        let rewritten =
            resolve_qualified(atom.raw_name(), atom.span(), scope, true)?.to_lowercase();
        if rewritten != atom.name() {
            atom.set_name(rewritten);
        }
    }
    Ok(())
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
    use flowlog_common::FileId;
    use rstest::rstest;

    use super::*;
    use crate::DataType;
    use crate::Lattice;
    use crate::Node;
    use crate::Predicate;
    use crate::Program;
    use crate::Rule;
    use crate::assert_err;
    use crate::test_harness::assembled;
    use crate::test_harness::parse_pair;

    fn init(instance: &str, comp: &str, args: &[&str]) -> InitDecl {
        InitDecl {
            instance: instance.to_string(),
            comp: comp.to_string(),
            args: args.iter().map(|s| (*s).to_string()).collect(),
            span: Span::DUMMY,
        }
    }

    fn comp(name: &str, type_params: &[&str], supertypes: Vec<SuperRef>) -> CompDecl {
        CompDecl {
            name: name.to_string(),
            type_params: type_params.iter().map(|s| (*s).to_string()).collect(),
            supertypes,
            body: vec![],
            span: Span::DUMMY,
        }
    }

    fn sref(name: &str, args: &[&str]) -> SuperRef {
        SuperRef {
            name: name.to_string(),
            args: args.iter().map(|s| (*s).to_string()).collect(),
            span: Span::DUMMY,
        }
    }

    fn inline(init: InitDecl, comps: HashMap<String, CompDecl>) -> Result<(), ParseError> {
        let mut assembler = Assembler::new(TypeRegistry::new());
        assembler.components = comps;
        assembler.inline_instance("", &HashMap::new(), &HashMap::new(), init, 0)
    }

    #[test]
    fn inline_of_unknown_component_is_rejected() {
        assert_err!(
            inline(init("c", "Container", &[]), HashMap::new()),
            ParseError::UnknownComponent { .. }
        );
    }

    #[test]
    fn inline_with_wrong_type_arg_count_is_rejected() {
        let comps = HashMap::from([("Pair".to_string(), comp("Pair", &["T"], vec![]))]);
        assert_err!(
            inline(init("p", "Pair", &["number", "symbol"]), comps),
            ParseError::ComponentArityMismatch { .. }
        );
    }

    #[test]
    fn inline_with_circular_inheritance_is_rejected() {
        let comps = HashMap::from([
            ("A".to_string(), comp("A", &[], vec![sref("B", &[])])),
            ("B".to_string(), comp("B", &[], vec![sref("A", &[])])),
        ]);
        assert_err!(
            inline(init("c", "A", &[]), comps),
            ParseError::CircularInheritance { .. }
        );
    }

    /// A cycle through the second parent is caught the same as through
    /// the first.
    #[test]
    fn inline_with_circular_inheritance_via_second_parent_is_rejected() {
        let comps = HashMap::from([
            ("Leaf".to_string(), comp("Leaf", &[], vec![])),
            (
                "A".to_string(),
                comp("A", &[], vec![sref("Leaf", &[]), sref("B", &[])]),
            ),
            ("B".to_string(), comp("B", &[], vec![sref("A", &[])])),
        ]);
        assert_err!(
            inline(init("c", "A", &[]), comps),
            ParseError::CircularInheritance { .. }
        );
    }

    /// Each parent binds its own type arguments: `Left<number>` and
    /// `Right<symbol>` splice into one instance with different column
    /// types.
    #[test]
    fn each_parent_binds_its_own_type_arguments() {
        let src = "
            .comp Left<T> { .decl L(x: T) }
            .comp Right<U> { .decl R(x: U) }
            .comp Both : Left<number>, Right<symbol> { .decl B(x: number) .output B }
            .init both = Both
        ";
        let program = assembled(src).expect("assembles");
        assert_eq!(
            find_relation(&program, "both\u{b7}l").data_type(),
            vec![DataType::Int32]
        );
        assert_eq!(
            find_relation(&program, "both\u{b7}r").data_type(),
            vec![DataType::String]
        );
        assert_eq!(
            find_relation(&program, "both\u{b7}b").data_type(),
            vec![DataType::Int32]
        );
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

    /// A relation declared by two parents is a redefinition, as in
    /// Souffle, not a silent merge.
    #[test]
    fn two_parents_declaring_the_same_relation_are_rejected() {
        let src = "
            .comp Left { .decl Foo(x: number) }
            .comp Right { .decl Foo(x: number) }
            .comp Both : Left, Right { .decl B(x: number) }
            .init both = Both
        ";
        assert_err!(assembled(src), ParseError::DuplicateDecl { .. });
    }

    /// `.override` reaches a relation declared by the second parent, and
    /// leaves the first parent's rules alone.
    #[test]
    fn override_reaches_the_second_parents_rules() {
        let src = "
            .decl Src(x: number)
            .decl Other(x: number)
            .output Src
            .comp Left { .decl Keep(x: number)  Keep(x) :- Src(x). }
            .comp Right { .decl Foo(x: number) overridable  Foo(x) :- Src(x). }
            .comp Both : Left, Right {
              .override Foo
              Foo(x) :- Other(x).
            }
            .init both = Both
        ";
        let program = assembled(src).expect("assembles");
        let bodies_of = |head: &str| -> Vec<Vec<&str>> {
            program
                .rules()
                .iter()
                .filter(|r| r.head().name() == head)
                .map(|r| r.rhs().iter().map(|p| p.name()).collect())
                .collect()
        };
        assert_eq!(bodies_of("both\u{b7}foo"), vec![vec!["other"]]);
        assert_eq!(bodies_of("both\u{b7}keep"), vec![vec!["src"]]);
    }

    /// A rule inside a comp body referencing `cfg.X`, where `cfg` is neither a
    /// nested `.init` instance nor a bound type-param, is an unresolved
    /// qualified reference. Parse a realistic comp, then inline it.
    #[test]
    fn inline_with_unresolved_qualified_ref_is_rejected() {
        let holder = CompDecl::from_parsed_rule(Node::new(
            parse_pair(
                Rule::comp_decl,
                ".comp Holder {\n  .decl R(x: symbol)\n  R(x) :- cfg.X(x).\n}",
            ),
            FileId::new(0),
        ))
        .expect("comp parses");
        let comps = HashMap::from([("Holder".to_string(), holder)]);
        assert_err!(
            inline(init("h", "Holder", &[]), comps),
            ParseError::UnresolvedQualifiedRef { .. }
        );
    }

    // --- `.override` validation (`validate_overrides`) ---

    fn raw_decl(name: &str, overridable: bool) -> RawItem {
        RawItem::Decl(RawRelation {
            name: name.to_string(),
            attrs: vec![],
            overridable,
            mutability: None,
            choice_domain: None,
            span: Span::DUMMY,
        })
    }

    /// The `.override <name>` map `validate_overrides` consumes, built through
    /// the real `collect_overrides` collapse.
    fn override_of(name: &str) -> HashMap<String, (Span, String)> {
        collect_overrides(&[RawItem::Override {
            name: name.to_string(),
            span: Span::DUMMY,
        }])
    }

    /// `.override Foo` alongside a *local* `.decl Foo`: the local decl would
    /// shadow the inherited target, making the override ambiguous.
    #[test]
    fn override_that_locally_redeclares_the_target_is_rejected() {
        assert_err!(
            validate_overrides(
                &override_of("Foo"),
                &[raw_decl("Foo", true)],
                &[raw_decl("Foo", true)],
            ),
            ParseError::OverrideRedeclaresRelation { .. }
        );
    }

    /// `.override Foo` with no inherited `Foo` to override.
    #[test]
    fn override_of_an_unknown_relation_is_rejected() {
        assert_err!(
            validate_overrides(&override_of("Foo"), &[], &[]),
            ParseError::OverrideUnknownRelation { .. }
        );
    }

    /// `.override Foo` where the inherited `Foo` was not declared `overridable`.
    #[test]
    fn override_of_a_non_overridable_relation_is_rejected() {
        assert_err!(
            validate_overrides(&override_of("Foo"), &[raw_decl("Foo", false)], &[]),
            ParseError::OverrideOfNonOverridable { .. }
        );
    }

    // --- End-to-end inlining (parse a whole program, inspect the inlined result) ---
    //
    // The inliner rewrites user-written `.` to `\u{b7}` (U+00B7) in prefixed
    // relation names, so a `.init s = Sub` produces facts keyed by `s\u{b7}foo`
    // rather than `s.foo`. These tests assert against the post-inliner form.

    fn find_relation<'a>(program: &'a Program, name: &str) -> &'a Relation {
        program
            .relations()
            .iter()
            .find(|r| r.name() == name)
            .unwrap_or_else(|| panic!("relation `{name}` not found"))
    }

    /// First-column integer values of `rel`'s facts. The override tests assert
    /// by tuple value rather than by parsed-AST structure. Facts are read at the
    /// assembled (pre-type-check) stage, so their columns are still `IntLit`.
    fn fact_numbers(program: &Program, rel: &str) -> Vec<i64> {
        program
            .facts()
            .get(rel)
            .unwrap_or_else(|| panic!("no facts for `{rel}`"))
            .iter()
            .map(|fact| match fact.columns[0].ty() {
                DataType::IntLit => fact.columns[0].text().parse().expect("integer spelling"),
                other => panic!("expected number in `{rel}`, got {other:?}"),
            })
            .collect()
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

    /// An `.output`/`.input` directive *inside* a component may target a
    /// relation declared in the enclosing (global) scope: the directive
    /// resolver falls through to the global relation set.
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

    /// `.override Foo` drops the parent's ground facts.
    #[test]
    fn override_drops_parent_facts() {
        let src = "
            .comp Base {
              .decl Foo(x: number) overridable
              Foo(1).
              Foo(2).
            }
            .comp Sub : Base {
              .override Foo
              Foo(10).
            }
            .init s = Sub
            .output s.Foo
        ";
        let program = assembled(src).expect("assembles");
        assert_eq!(fact_numbers(&program, "s\u{b7}foo"), vec![10]);
    }

    /// `.override` replaces a derived rule, not just facts.
    #[test]
    fn override_drops_parent_derived_rule() {
        let src = "
            .comp Base {
              .decl Foo(x: number) overridable
              .decl Seed(x: number)
              Foo(x) :- Seed(x).
            }
            .comp Sub : Base {
              .override Foo
              Foo(x) :- Seed(x), x > 5.
            }
            .init s = Sub
            .input s.Seed(IO=\"file\", filename=\"Seed.csv\", delimiter=\",\")
            .output s.Foo
        ";
        let program = assembled(src).expect("assembles");
        let rules: Vec<_> = program
            .rules()
            .iter()
            .filter(|r| r.head().name() == "s\u{b7}foo")
            .collect();
        assert_eq!(rules.len(), 1, "exactly one s\u{b7}foo rule survives");
        let has_compare = rules[0]
            .rhs()
            .iter()
            .any(|p| matches!(p, Predicate::Compare(_)));
        assert!(has_compare, "override's filtered rule should survive");
    }

    /// `overridable` without `.override` is a no-op: the parent's facts remain.
    #[test]
    fn overridable_without_override_keeps_parent_facts() {
        let src = "
            .comp Base {
              .decl Foo(x: number) overridable
              Foo(1).
            }
            .comp Sub : Base { }
            .init s = Sub
            .output s.Foo
        ";
        let program = assembled(src).expect("assembles");
        let tuples = program.facts().get("s\u{b7}foo").expect("s\u{b7}foo facts");
        assert_eq!(tuples.len(), 1);
    }

    /// Diamond inheritance: Mid's override wins through to Bot.
    #[test]
    fn override_propagates_through_inheritance_chain() {
        let src = "
            .comp Top  { .decl Foo(x: number) overridable  Foo(1). }
            .comp Mid1 : Top { .override Foo  Foo(2). }
            .comp Bot  : Mid1 { }
            .init b = Bot
            .output b.Foo
        ";
        let program = assembled(src).expect("assembles");
        assert_eq!(fact_numbers(&program, "b\u{b7}foo"), vec![2]);
    }

    /// Parametric: `.comp X<T>` declares `Foo(x: T) overridable`, a subcomponent
    /// overrides it, and type substitution still flows through.
    #[test]
    fn override_parametric_type_substitution() {
        let src = "
            .comp Base<T> {
              .decl Foo(x: T) overridable
              Foo(0).
            }
            .comp Sub<T> : Base<T> {
              .override Foo
              Foo(42).
            }
            .init s = Sub<number>
            .output s.Foo
        ";
        let program = assembled(src).expect("assembles");
        assert_eq!(fact_numbers(&program, "s\u{b7}foo"), vec![42]);
    }

    /// `.override` with zero replacement rules drops the parent's derivations
    /// and leaves nothing in their place.
    #[test]
    fn override_to_empty_drops_parent_derivations() {
        let src = "
            .comp Base {
              .decl Foo(x: number) overridable
              Foo(1).
            }
            .comp Sub : Base {
              .override Foo
            }
            .init s = Sub
            .output s.Foo
        ";
        let program = assembled(src).expect("assembles");
        assert!(program.facts().get("s\u{b7}foo").is_none());
        assert!(
            program
                .rules()
                .iter()
                .all(|r| r.head().name() != "s\u{b7}foo")
        );
    }

    /// Two `.override Foo` directives are redundant but not an error: they
    /// collapse to a single override.
    #[test]
    fn double_override_is_accepted() {
        let src = "
            .comp Base {
              .decl Foo(x: number) overridable
              Foo(1).
            }
            .comp Sub : Base {
              .override Foo
              .override Foo
              Foo(10).
            }
            .init s = Sub
            .output s.Foo
        ";
        let program = assembled(src).expect("assembles");
        let tuples = program.facts().get("s\u{b7}foo").expect("s\u{b7}foo facts");
        assert_eq!(tuples.len(), 1);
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

    /// Relation names inside an aggregate resolve in the component's scope,
    /// like the rule's own atoms.
    #[test]
    fn atoms_inside_an_aggregate_are_qualified() {
        let src = "
            .comp C {
              .decl E(x: number)
              .decl H(x: number, n: number)
              H(x, n) :- E(x), n = count : { E(y), y > x }.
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
        let names: Vec<&str> = rule.body_atoms().iter().map(|a| a.name()).collect();
        assert_eq!(names, ["c\u{b7}e", "c\u{b7}e"]);
    }

    /// A component's declaration keeps its lattice column through inlining.
    #[test]
    fn a_component_lattice_survives_inlining() {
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
        assert_eq!(relation.lattice(), Some((1, Lattice::Min)));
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

    #[test]
    fn a_component_choice_domain_naming_no_column_is_rejected() {
        let src = "
            .comp C {
              .decl T(u: number) choice-domain w
            }
            .init c = C
        ";
        assert_err!(
            assembled(src),
            ParseError::UnknownChoiceColumn { relation, column, .. }
                if relation == "T" && column == "w"
        );
    }
}
