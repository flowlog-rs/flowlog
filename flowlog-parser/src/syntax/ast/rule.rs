//! Rules for FlowLog Datalog programs.
//!
//! - [`FlowLogRule`]: `head :- p1, p2, ..., pn.`, a single derived head
//!   and the body predicates that must all hold.

use std::collections::HashSet;
use std::fmt;

use educe::Educe;
use flowlog_common::FileId;
use flowlog_common::Span;
use pest::iterators::Pair;

use super::AggregateExpr;
use super::Arithmetic;
use super::Atom;
use super::AtomArg;
use super::ComparisonOperator;
use super::Constant;
use super::Factor;
use super::Head;
use super::HeadArg;
use super::Predicate;
use super::Variable;
use super::VariantExpr;
use super::predicate;
use crate::Node;
use crate::Rule;
use crate::error::ParseError;
use crate::error::grammar_bug;

/// A complete FlowLog rule: `head :- p1, ..., pn.`
#[derive(Debug, Clone, Educe)]
#[educe(PartialEq, Eq, Hash)]
pub struct FlowLogRule {
    head: Head,
    rhs: Vec<Predicate>,
    #[educe(PartialEq(ignore), Hash(ignore))]
    span: Span,
    /// Tombstone for the future cost-based optimizer: when true, the user
    /// supplied a `.plan` hint and the positive-atom order in `rhs` has
    /// already been permuted to match it; the optimizer must not reorder.
    plan_pinned: bool,
    /// The value of each assignment whose variable the rule does not read,
    /// resolved over the variables the body binds. Substitution copies a
    /// value to where its variable is read, so these stand nowhere in the
    /// rule; it keeps them here for the type check, which drops them. Empty
    /// before and after.
    unread_values: Vec<Arithmetic>,
}

impl fmt::Display for FlowLogRule {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{} :- {}.",
            self.head,
            self.rhs
                .iter()
                .map(|p| p.to_string())
                .collect::<Vec<_>>()
                .join(", ")
        )
    }
}

impl FlowLogRule {
    /// Creates a synthesized rule with no source location (`Span::DUMMY`)
    /// and no `.plan` pin.
    // TODO: pub(crate) once flowlog-planner's catalog stops hand-constructing
    // rules (rewrites should go through a sanctioned API).
    #[must_use]
    pub fn new(head: Head, rhs: Vec<Predicate>) -> Self {
        Self {
            head,
            rhs,
            span: Span::DUMMY,
            plan_pinned: false,
            unread_values: Vec::new(),
        }
    }

    /// Number of positive atoms in the body.
    #[must_use]
    #[inline]
    pub fn positive_atom_count(&self) -> usize {
        self.rhs
            .iter()
            .filter(|p| matches!(p, Predicate::PositiveAtom(_)))
            .count()
    }

    /// Returns this rule with the unit's atom `@unit()` ([`Atom::UNIT_NAME`])
    /// first in its body when the body has no positive atom and no
    /// aggregate, else `None`. Such a body only tests rows; reading the
    /// unit, it derives its head once when every test passes, as Souffle
    /// does. The rule keeps its span.
    #[must_use]
    pub fn to_unit_reading(&self) -> Option<Self> {
        let reads_rows = self.rhs.iter().any(|predicate| match predicate {
            Predicate::PositiveAtom(_) | Predicate::Aggregate(_) => true,
            Predicate::NegativeAtom(_) | Predicate::Compare(_) => false,
        });
        if reads_rows {
            return None;
        }
        let mut rule = self.clone();
        rule.rhs.insert(0, Predicate::PositiveAtom(Atom::unit()));
        Some(rule)
    }

    /// Variables the rule binds: those of its positive body atoms and each
    /// aggregate's variable; constants and placeholders bind nothing. A
    /// variable used anywhere else in the rule must be one of them to have
    /// a value.
    #[must_use]
    pub fn bound_vars(&self) -> HashSet<&Variable> {
        predicate::bound_vars(&self.rhs)
    }

    /// Variables the rule's assignments define, each from
    /// [`Self::bound_vars`]. Substitution leaves only those a negated atom
    /// reads: an atom argument cannot hold a computed value, so the planner
    /// computes the variable for the atom instead.
    #[must_use]
    pub(crate) fn assigned_vars(&self) -> HashSet<&Variable> {
        predicate::assigned_vars(&self.rhs, &self.bound_vars())
    }

    /// Every atom the body reads, positive or negated, those inside
    /// aggregates included, in source order.
    #[must_use]
    pub fn body_atoms(&self) -> Vec<&Atom> {
        predicate::body_atoms(&self.rhs)
    }

    /// [`Self::body_atoms`], mutably.
    pub(crate) fn body_atoms_mut(&mut self) -> Vec<&mut Atom> {
        fn collect<'a>(predicates: &'a mut [Predicate], out: &mut Vec<&'a mut Atom>) {
            for predicate in predicates {
                match predicate {
                    Predicate::PositiveAtom(atom) | Predicate::NegativeAtom(atom) => out.push(atom),
                    Predicate::Aggregate(aggregate) => collect(aggregate.body_mut(), out),
                    Predicate::Compare(_) => {}
                }
            }
        }
        let mut atoms = Vec::new();
        collect(&mut self.rhs, &mut atoms);
        atoms
    }

    /// Whether the rule's positive-atom order is pinned by a user `.plan`
    /// (a future cost-based optimizer must not reorder it).
    #[must_use]
    #[inline]
    pub fn plan_pinned(&self) -> bool {
        self.plan_pinned
    }

    /// Reorders the positive atoms in `rhs`, leaving negations /
    /// comparisons / fn-calls in their original global slots. Marks the
    /// rule as `plan_pinned`.
    ///
    /// `order` is a gather: the atom landing in positive position `i` is
    /// the one originally at `order[i]`. It must be a permutation of
    /// `0..positive_atom_count()`; the caller validates, and debug builds
    /// re-check the length only.
    pub(crate) fn apply_plan_order(&mut self, order: &[usize]) {
        let pos_indices: Vec<usize> = self
            .rhs
            .iter()
            .enumerate()
            .filter_map(|(i, p)| matches!(p, Predicate::PositiveAtom(_)).then_some(i))
            .collect();

        debug_assert_eq!(order.len(), pos_indices.len());

        // Cycle-decomposition in place: for each cycle of `order`, rotate
        // the positive atoms via `Vec::swap`. Zero clones, one bitmap
        // allocation. Correctness sketch: applying the swaps along each
        // cycle resolves all but the last element automatically, since by
        // then the cycle's other slots already hold their final values.
        let n = order.len();
        let mut visited = vec![false; n];
        for start in 0..n {
            if visited[start] {
                continue;
            }
            let mut current = start;
            while !visited[current] {
                visited[current] = true;
                let next = order[current];
                if next != current && !visited[next] {
                    self.rhs.swap(pos_indices[current], pos_indices[next]);
                }
                current = next;
            }
        }

        self.plan_pinned = true;
    }

    /// Source location this rule was parsed from.
    #[must_use]
    #[inline]
    pub fn span(&self) -> Span {
        self.span
    }

    /// Rule head.
    #[must_use]
    #[inline]
    pub fn head(&self) -> &Head {
        &self.head
    }

    /// Rule body (right-hand side predicates).
    #[must_use]
    #[inline]
    pub fn rhs(&self) -> &[Predicate] {
        &self.rhs
    }

    #[inline]
    pub(crate) fn head_mut(&mut self) -> &mut Head {
        &mut self.head
    }

    #[inline]
    pub(crate) fn rhs_mut(&mut self) -> &mut [Predicate] {
        &mut self.rhs
    }

    /// Replaces the rule body wholesale; unlike [`Self::rhs_mut`], this
    /// can change the number of predicates.
    #[inline]
    pub(crate) fn set_rhs(&mut self, rhs: Vec<Predicate>) {
        self.rhs = rhs;
    }

    /// The values of the assignments whose variable the rule does not read,
    /// between substitution and the end of the type check.
    #[must_use]
    #[inline]
    pub(crate) fn unread_values(&self) -> &[Arithmetic] {
        &self.unread_values
    }

    #[inline]
    pub(crate) fn set_unread_values(&mut self, values: Vec<Arithmetic>) {
        self.unread_values = values;
    }

    /// Extract constants from a fact's head.
    ///
    /// Returns [`ParseError::GroundRuleNotConst`] if any head argument is
    /// not a simple constant, e.g. an unbound variable (`k(E).`), an
    /// aggregate, or a non-constant arithmetic expression.
    pub fn extract_constants_from_head(&self) -> Result<Vec<Constant>, ParseError> {
        let args = self.head.head_arguments();
        let mut out = Vec::with_capacity(args.len());
        let not_const = || ParseError::GroundRuleNotConst {
            span: self.head.span(),
        };
        for arg in args {
            let HeadArg::Arith(arith) = arg else {
                return Err(not_const());
            };
            let Factor::Const(c) = arith.init() else {
                return Err(not_const());
            };
            if !arith.is_const() {
                return Err(not_const());
            }
            out.push(c.clone());
        }
        Ok(out)
    }

    /// Parses a `rule` node into the rules it denotes.
    ///
    /// One source clause can denote several rules: multi-head (`a, b :- ...`)
    /// and multi-body (`... :- p ; q`, including nested `(p ; q)`) each fan
    /// out by cross-product, so H heads and B body alternatives yield H*B
    /// rules. A trailing `.plan` then pins the join order of all of them.
    ///
    /// Grammar: `rule_heads ":-" rule_bodies "." plan_directive?`.
    pub(crate) fn expand_from_parsed_rule(
        parsed_rule: Pair<Rule>,
        file: FileId,
    ) -> Result<Vec<Self>, ParseError> {
        let node = Node::new(parsed_rule, file);
        let span = node.span();
        let mut children = node.children();

        let heads: Vec<Head> = children
            .require(Rule::rule_heads)?
            .children()
            .map(Node::lower)
            .collect::<Result<_, _>>()?;
        let bodies = expand_bodies(children.require(Rule::rule_bodies)?)?;

        // Fan out to one rule per (head, body-alternative) pair: multi-head
        // and multi-body both multiply here.
        let mut rules = Vec::with_capacity(heads.len() * bodies.len());
        for head in &heads {
            for body in &bodies {
                let mut rule = Self {
                    head: head.clone(),
                    rhs: body.clone(),
                    span,
                    plan_pinned: false,
                    unread_values: Vec::new(),
                };
                rule.hoist_aggregates();
                rule.hoist_atom_values();
                rule.name_placeholders();
                rule.name_aggregate_locals()?;
                rule.split_tuple_equalities()?;
                rules.push(rule);
            }
        }

        // A trailing `.plan` pins the join order of every one of them.
        if let Some(plan) = children.take_if(Rule::plan_directive) {
            pin_plan(&mut rules, plan)?;
        }
        Ok(rules)
    }
}

// =============================================================================
// Aggregate hoisting
// =============================================================================

impl FlowLogRule {
    /// Moves every aggregate expression out of the head and the
    /// comparisons into a [`Predicate::Aggregate`] binding of a fresh
    /// variable, `@agg_<n>`, which replaces it. A body aggregate's binding
    /// goes just before the comparison it came from; a head aggregate's goes
    /// at the end of the body. `c = count : { ... }` thus becomes
    /// `@agg_0 = count : { ... }, c = @agg_0`, and assignment substitution
    /// later equates `c` with the binding.
    ///
    /// An aggregate's own body and target are hoisted the same way, into its
    /// body: the target plays the head's part. Variables number aggregates
    /// in the order their bindings are made, an outer one before those it
    /// holds.
    fn hoist_aggregates(&mut self) {
        let mut next_var = 0;
        let mut rhs = hoist_body(std::mem::take(&mut self.rhs), &mut next_var);
        let mut bind = |aggregate| bind_aggregate(&mut rhs, &mut next_var, aggregate);
        for arg in self.head.head_arguments_mut() {
            match arg {
                HeadArg::Var(_) => {}
                HeadArg::Arith(arith) => arith.hoist_aggregates(&mut bind),
            }
        }
        self.rhs = rhs;
    }
}

/// Returns `body` with the aggregates of its comparisons and of the
/// patterns in its atoms hoisted, each bound just before the predicate
/// that held it.
fn hoist_body(body: Vec<Predicate>, next_var: &mut usize) -> Vec<Predicate> {
    let mut hoisted = Vec::with_capacity(body.len());
    for mut predicate in body {
        let mut bind = |aggregate| bind_aggregate(&mut hoisted, next_var, aggregate);
        match &mut predicate {
            Predicate::Compare(cmp) => {
                cmp.left_mut().hoist_aggregates(&mut bind);
                cmp.right_mut().hoist_aggregates(&mut bind);
            }
            Predicate::PositiveAtom(atom) | Predicate::NegativeAtom(atom) => {
                for arg in atom.arguments_mut() {
                    match arg {
                        AtomArg::Pattern(pattern) => {
                            for field in pattern.args_mut() {
                                field.hoist_aggregates(&mut bind);
                            }
                        }
                        AtomArg::Var(_) | AtomArg::Const(_) | AtomArg::Placeholder => {}
                    }
                }
            }
            // A binding is what this hoist makes: a body holds none yet.
            Predicate::Aggregate(_) => {}
        }
        hoisted.push(predicate);
    }
    hoisted
}

/// Appends the binding of `expr` to the next fresh variable,
/// `@agg_<next_var>`, which no source can spell, and returns that variable.
/// The aggregates `expr` holds are hoisted into its body first.
fn bind_aggregate(
    rhs: &mut Vec<Predicate>,
    next_var: &mut usize,
    mut expr: AggregateExpr,
) -> Variable {
    let var = Variable::Aggregate(*next_var);
    *next_var += 1;
    expr.set_var(var.clone());
    let mut body = hoist_body(std::mem::take(expr.body_mut()), next_var);
    if let Some(target) = expr.target_mut() {
        target.hoist_aggregates(&mut |aggregate| bind_aggregate(&mut body, next_var, aggregate));
    }
    *expr.body_mut() = body;
    rhs.push(Predicate::Aggregate(expr));
    var
}

// =============================================================================
// Atom value hoisting
// =============================================================================

impl FlowLogRule {
    /// Leaves in the body's atoms, those inside aggregates included, only
    /// what an atom can match its rows against: a fresh variable,
    /// `@pat_<n>`, takes the place of any other expression, and a
    /// comparison just after the atom equates it with the expression.
    ///
    /// - A pattern in a positive atom keeps the variables, constants and
    ///   `_` among its arguments, and the patterns holding only those.
    ///   `R($Cst(x + 1))` thus becomes `R($Cst(@pat_0)), @pat_0 = x + 1`,
    ///   which reads `x` where the atom binds every variable it names.
    /// - A variant in a negated atom is a value to look up. `!R($Cst(x))`
    ///   becomes `!R(@pat_0), @pat_0 = $Cst(x)`.
    ///
    /// Runs after [`Self::hoist_aggregates`]: an aggregate written as an
    /// argument is a value too, though its variable now stands alone.
    fn hoist_atom_values(&mut self) {
        let mut next_var = 0;
        self.rhs = hoist_body_values(std::mem::take(&mut self.rhs), &mut next_var);
    }
}

/// [`FlowLogRule::hoist_atom_values`] for `body`.
fn hoist_body_values(body: Vec<Predicate>, next_var: &mut usize) -> Vec<Predicate> {
    let mut hoisted = Vec::with_capacity(body.len());
    for mut predicate in body {
        let mut comparisons = Vec::new();
        match &mut predicate {
            Predicate::PositiveAtom(atom) => {
                for pattern in atom.patterns_mut() {
                    hoist_pattern_values(pattern, next_var, &mut comparisons);
                }
            }
            Predicate::NegativeAtom(atom) => {
                for arg in atom.arguments_mut() {
                    *arg = match std::mem::replace(arg, AtomArg::Placeholder) {
                        AtomArg::Pattern(variant) => {
                            let span = variant.span();
                            let factor = Factor::Variant(variant);
                            let value = Arithmetic::new_with_span(factor, vec![], span);
                            AtomArg::Var(equate_fresh(value, next_var, &mut comparisons))
                        }
                        other @ (AtomArg::Var(_) | AtomArg::Const(_) | AtomArg::Placeholder) => {
                            other
                        }
                    };
                }
            }
            Predicate::Compare(_) => {}
            Predicate::Aggregate(aggregate) => {
                let body = std::mem::take(aggregate.body_mut());
                *aggregate.body_mut() = hoist_body_values(body, next_var);
            }
        }
        hoisted.push(predicate);
        hoisted.extend(comparisons);
    }
    hoisted
}

/// Takes the computed arguments out of `pattern`, a pattern in a positive
/// atom, and out of the patterns among its arguments. The variable of a
/// hoisted aggregate stands for a computed one.
fn hoist_pattern_values(
    pattern: &mut VariantExpr,
    next_var: &mut usize,
    comparisons: &mut Vec<Predicate>,
) {
    for arg in pattern.args_mut() {
        if let Some(inner) = arg.as_variant_mut() {
            hoist_pattern_values(inner, next_var, comparisons);
            continue;
        }
        let is_named = matches!(arg.as_var(), Some(Variable::Named(_)));
        if is_named || arg.is_const() || arg.is_placeholder() {
            continue;
        }
        let value = std::mem::replace(arg, Arithmetic::new(Factor::Placeholder, vec![]));
        *arg = Arithmetic::var(equate_fresh(value, next_var, comparisons));
    }
}

/// Pushes onto `comparisons` the equality of the next fresh variable,
/// `@pat_<next_var>`, and `value`, located where `value` is, and returns
/// that variable.
fn equate_fresh(
    value: Arithmetic,
    next_var: &mut usize,
    comparisons: &mut Vec<Predicate>,
) -> Variable {
    let var = Variable::Pattern(*next_var);
    *next_var += 1;
    let span = value.span();
    comparisons.push(Predicate::equality(
        Arithmetic::var(var.clone()),
        value,
        span,
    ));
    var
}

// =============================================================================
// Placeholder naming
// =============================================================================

impl FlowLogRule {
    /// Replaces each `_` in the head and the body, aggregates' targets and
    /// bodies included, by its own [`Variable::Anonymous`], numbered in
    /// source order, the body before the head: a `_` is a variable nothing
    /// else names, so the usual rules decide what, if anything, gives it a
    /// value. One that is an argument of an atom, or of a pattern in one,
    /// reads nothing and stays: the only [`Factor::Placeholder`] a rule
    /// holds after this is an argument of a pattern.
    fn name_placeholders(&mut self) {
        let mut next = 0;
        name_body_placeholders(&mut self.rhs, &mut next);
        for arg in self.head.head_arguments_mut() {
            match arg {
                HeadArg::Var(_) => {}
                HeadArg::Arith(arith) => arith.name_placeholders(&mut next),
            }
        }
    }
}

/// [`FlowLogRule::name_placeholders`] for `body`: each comparison's sides,
/// and each aggregate's target before its body.
fn name_body_placeholders(body: &mut [Predicate], next: &mut usize) {
    for predicate in body {
        match predicate {
            Predicate::PositiveAtom(_) | Predicate::NegativeAtom(_) => {}
            Predicate::Compare(cmp) => {
                cmp.left_mut().name_placeholders(next);
                cmp.right_mut().name_placeholders(next);
            }
            Predicate::Aggregate(aggregate) => {
                if let Some(target) = aggregate.target_mut() {
                    target.name_placeholders(next);
                }
                name_body_placeholders(aggregate.body_mut(), next);
            }
        }
    }
}

// =============================================================================
// Aggregate scopes
// =============================================================================

impl FlowLogRule {
    /// Gives each aggregate the names that belong to it alone, as
    /// [`Variable::Local`]. A name belongs to the outermost place that uses
    /// it outside the aggregates that place holds: the rule, in its head or
    /// its body, or else an aggregate, in its target or its braces. The
    /// aggregates held there share the name. In
    /// `a = count : { N(n) }, b = count : { M(n) }`, as in Souffle, the two
    /// `n` are thus two variables; with `K(n)` beside them, they are one.
    ///
    /// Runs after [`Self::hoist_aggregates`], which leaves each aggregate in
    /// a predicate of its own, numbered, and after
    /// [`Self::hoist_atom_values`], which knows a variable that a pattern
    /// binds by its being [`Variable::Named`].
    fn name_aggregate_locals(&mut self) -> Result<(), ParseError> {
        let head_vars = self.head.head_arguments().iter().flat_map(HeadArg::vars);
        let mut of_rule: HashSet<Variable> = head_vars.cloned().collect();
        of_rule.extend(predicate::own_vars(&self.rhs).into_iter().cloned());
        for predicate in &mut self.rhs {
            if let Predicate::Aggregate(aggregate) = predicate {
                aggregate.name_locals(&of_rule)?;
            }
        }
        Ok(())
    }
}

// =============================================================================
// Tuple equality splitting
// =============================================================================

impl FlowLogRule {
    /// Replaces each `=` between two tuple literals, in the body and in
    /// every aggregate's body, by one equality per field, nested literals
    /// in turn: `(a, b) = (x, y)` becomes `a = x, b = y`. Fails with
    /// [`ParseError::TupleDestructure`] when the two literals differ in
    /// width. After it, a tuple literal beside `=` faces a non-literal.
    fn split_tuple_equalities(&mut self) -> Result<(), ParseError> {
        self.rhs = split_tuple_equalities_in(std::mem::take(&mut self.rhs))?;
        Ok(())
    }
}

/// Returns `body` with each equality of two tuple literals split into one
/// per field, aggregates' bodies included.
fn split_tuple_equalities_in(body: Vec<Predicate>) -> Result<Vec<Predicate>, ParseError> {
    let mut split = Vec::with_capacity(body.len());
    for mut predicate in body {
        match &mut predicate {
            Predicate::Compare(cmp) if *cmp.operator() == ComparisonOperator::Equal => {
                match (cmp.left().as_tuple(), cmp.right().as_tuple()) {
                    (Some(left), Some(right)) => zip_fields(left, right, cmp.span(), &mut split)?,
                    (Some(_), None) | (None, Some(_)) | (None, None) => split.push(predicate),
                }
            }
            Predicate::Aggregate(aggregate) => {
                let inner = split_tuple_equalities_in(std::mem::take(aggregate.body_mut()))?;
                *aggregate.body_mut() = inner;
                split.push(predicate);
            }
            Predicate::PositiveAtom(_) | Predicate::NegativeAtom(_) | Predicate::Compare(_) => {
                split.push(predicate);
            }
        }
    }
    Ok(split)
}

/// Pushes onto `out` one equality per field pair of `left` and `right`,
/// each at `span`, the equality they came from.
fn zip_fields(
    left: &[Arithmetic],
    right: &[Arithmetic],
    span: Span,
    out: &mut Vec<Predicate>,
) -> Result<(), ParseError> {
    if left.len() != right.len() {
        return Err(ParseError::TupleDestructure {
            span,
            detail: format!(
                "the two sides have {} and {} field(s)",
                left.len(),
                right.len()
            ),
        });
    }
    for (l, r) in left.iter().zip(right) {
        match (l.as_tuple(), r.as_tuple()) {
            (Some(l), Some(r)) => zip_fields(l, r, span, out)?,
            (Some(_), None) | (None, Some(_)) | (None, None) => {
                out.push(Predicate::equality(l.clone(), r.clone(), span));
            }
        }
    }
    Ok(())
}

// =============================================================================
// Body expansion: `,` conjunction, `;` disjunction
// =============================================================================

/// Expands the `;` alternatives in `rule_bodies` or `paren_bodies`, preserving
/// their source order. Each alternative is a conjunction of predicates.
fn expand_bodies(node: Node) -> Result<Vec<Vec<Predicate>>, ParseError> {
    let mut alternatives = Vec::new();
    for conjunction in node.children() {
        alternatives.extend(expand_conjunction(conjunction)?);
    }
    Ok(alternatives)
}

/// Expands a `predicates` or `paren_items` conjunction. Nested disjunctions
/// multiply its alternatives; ordinary predicates append to each alternative.
fn expand_conjunction(node: Node) -> Result<Vec<Vec<Predicate>>, ParseError> {
    let mut alternatives: Vec<Vec<Predicate>> = vec![Vec::new()];
    // Comma-only groups are associative. Keep their remaining siblings here
    // so deeply nested conjunctions need neither recursive calls nor repeated
    // copies of an already-expanded body. Only real disjunctions recurse.
    let mut pending = vec![node.children()];
    while let Some(items) = pending.last_mut() {
        let Some(item) = items.next() else {
            pending.pop();
            continue;
        };
        let Some(group) = condition_group(item.clone())? else {
            let predicate: Predicate = item.lower()?;
            for alternative in &mut alternatives {
                alternative.push(predicate.clone());
            }
            continue;
        };

        let mut bodies = group.clone().children();
        let first = bodies.next_any("condition group body")?;
        if bodies.next().is_none() {
            pending.push(first.children());
            continue;
        }

        let nested = expand_bodies(group)?;
        // An empty prefix adds no predicates. Taking the nested alternatives
        // avoids cloning every result through surrounding disjunctions.
        if let [prefix] = alternatives.as_slice()
            && prefix.is_empty()
        {
            alternatives = nested;
            continue;
        }
        let mut crossed = Vec::with_capacity(alternatives.len() * nested.len());
        for prefix in &alternatives {
            for suffix in &nested {
                let mut body = prefix.clone();
                body.extend(suffix.iter().cloned());
                crossed.push(body);
            }
        }
        alternatives = crossed;
    }
    Ok(alternatives)
}

/// Returns the body of a bare condition group, or `None` for a value or
/// individual predicate. A trailing comma is valid for tuples, not groups.
fn condition_group(mut node: Node) -> Result<Option<Node>, ParseError> {
    loop {
        match node.rule() {
            Rule::paren_factor => {
                let mut children = node.children();
                let body = children.require(Rule::paren_bodies)?;
                if let Some(comma) = children.next() {
                    return Err(ParseError::Syntax {
                        span: comma.span(),
                        message: "a condition group cannot end with a comma".into(),
                    });
                }
                return Ok(Some(body));
            }
            Rule::predicate
            | Rule::paren_item
            | Rule::disjunction_group
            | Rule::arithmetic_expr
            | Rule::factor => {
                let mut children = node.children();
                let first = children.next_any("body item")?;
                // Operators belong to the whole predicate. Stripping them
                // would mistake `(x) > 0` or `(Edge(x)) + 1` for a body group.
                if children.next().is_some() {
                    return Ok(None);
                }
                node = first;
            }
            _ => return Ok(None),
        }
    }
}

// =============================================================================
// `.plan` join-order hints
// =============================================================================

/// Pins the join order of every rule a clause expanded to (they share the
/// clause, so they share the hint) from its trailing `.plan` node.
fn pin_plan(rules: &mut [FlowLogRule], plan: Node) -> Result<(), ParseError> {
    let (span, indices) = parse_plan_indices(plan)?;
    for rule in rules {
        apply_indices_to_rule(rule, span, &indices)?;
    }
    Ok(())
}

/// Parses a `plan_directive` node into its span and raw 1-based indices.
fn parse_plan_indices(node: Node) -> Result<(Span, Vec<usize>), ParseError> {
    let span = node.span();
    let mut raw_indices = Vec::new();
    for child in node.children() {
        match child.rule() {
            Rule::plan_index => {
                let parsed: usize = child
                    .text()
                    .parse()
                    .map_err(|_| grammar_bug("plan_index is not a valid integer"))?;
                raw_indices.push(parsed);
            }
            other => {
                return Err(grammar_bug(format!(
                    "plan_directive unexpected child rule {other:?}"
                )));
            }
        }
    }
    Ok((span, raw_indices))
}

/// Validates `.plan` indices and applies them to `rule`. Indices are
/// 1-based positions of the body's positive atoms only, and must be a
/// permutation of `1..=k` where `k` is the positive-atom count.
fn apply_indices_to_rule(
    rule: &mut FlowLogRule,
    span: Span,
    raw_indices: &[usize],
) -> Result<(), ParseError> {
    let k = rule.positive_atom_count();
    if raw_indices.len() != k {
        return Err(ParseError::PlanArityMismatch {
            span,
            expected: k,
            found: raw_indices.len(),
        });
    }
    let mut seen = vec![false; k];
    let mut order: Vec<usize> = Vec::with_capacity(k);
    for &idx in raw_indices {
        if idx == 0 || idx > k {
            return Err(ParseError::PlanIndexOutOfRange {
                span,
                index: idx,
                max: k,
            });
        }
        let zero = idx - 1;
        if seen[zero] {
            return Err(ParseError::PlanDuplicateIndex { span, index: idx });
        }
        seen[zero] = true;
        order.push(zero);
    }
    rule.apply_plan_order(&order);
    Ok(())
}

#[cfg(test)]
mod tests {
    use flowlog_common::FileId;
    use pest::Parser as _;
    use rstest::rstest;

    use super::Constant;
    use super::*;
    use crate::FlowLogParser;
    use crate::assert_err;
    use crate::ast::Arithmetic;
    use crate::ast::Factor;
    use crate::test_harness::parse_pair;
    use crate::test_harness::parse_rule;
    use crate::types::DataType;

    // `.plan` operates on a built `FlowLogRule`, so `parse_rule` produces the
    // input by parsing one; the producer under test is then called directly.

    /// A `.plan` permutation reorders the positive atoms (1-based, gather
    /// order) and slides them *under* negations, which keep their slots. The
    /// rule is pinned so a later optimizer won't reorder it.
    #[test]
    fn apply_indices_permutes_positive_atoms_under_negations() {
        let mut rule = parse_rule("h(X) :- a(X), !d(X), b(X), c(X).");
        assert!(!rule.plan_pinned(), "a parsed rule starts unpinned");
        apply_indices_to_rule(&mut rule, Span::DUMMY, &[3, 1, 2]).expect("valid plan");
        let labelled: Vec<String> = rule
            .rhs()
            .iter()
            .map(|p| match p {
                Predicate::PositiveAtom(a) => a.name().to_string(),
                Predicate::NegativeAtom(a) => format!("!{}", a.name()),
                other => other.to_string(),
            })
            .collect();
        assert_eq!(labelled, ["c", "!d", "a", "b"]);
        assert!(rule.plan_pinned(), "a successful .plan pins the rule");
    }

    /// The index count must equal the positive-atom count.
    #[test]
    fn apply_indices_rejects_arity_mismatch() {
        let mut rule = parse_rule("h(X) :- a(X), b(X).");
        assert_err!(
            apply_indices_to_rule(&mut rule, Span::DUMMY, &[1, 2, 3]),
            ParseError::PlanArityMismatch {
                expected: 2,
                found: 3,
                ..
            }
        );
    }

    /// Index 0 or one past the positive-atom count is out of range.
    #[test]
    fn apply_indices_rejects_out_of_range_index() {
        let mut rule = parse_rule("h(X) :- a(X), b(X).");
        assert_err!(
            apply_indices_to_rule(&mut rule, Span::DUMMY, &[1, 3]),
            ParseError::PlanIndexOutOfRange {
                index: 3,
                max: 2,
                ..
            }
        );
    }

    /// Each index must appear exactly once.
    #[test]
    fn apply_indices_rejects_duplicate_index() {
        let mut rule = parse_rule("h(X) :- a(X), b(X).");
        assert_err!(
            apply_indices_to_rule(&mut rule, Span::DUMMY, &[1, 1]),
            ParseError::PlanDuplicateIndex { index: 1, .. }
        );
    }

    /// A trailing `.plan` parses as part of its rule and permutes it: the
    /// grammar binds the two, so `expand_from_parsed_rule` applies the hint.
    #[test]
    fn trailing_plan_permutes_the_rule() {
        let rule = parse_rule("h(X) :- a(X), b(X), c(X).\n.plan (3, 1, 2)");
        let names: Vec<&str> = rule
            .rhs()
            .iter()
            .filter_map(|p| match p {
                Predicate::PositiveAtom(a) => Some(a.name()),
                _ => None,
            })
            .collect();
        assert_eq!(names, ["c", "a", "b"]);
        assert!(rule.plan_pinned());
    }

    fn head_const(v: Constant) -> HeadArg {
        HeadArg::Arith(Arithmetic::new(Factor::Const(v), vec![]))
    }

    #[test]
    fn extract_constants() {
        let head = Head::new(
            "facts".into(),
            vec![
                head_const(Constant::new(DataType::IntLit, "42")),
                head_const(Constant::new(DataType::String, "hello")),
            ],
        );
        let r = FlowLogRule::new(head, vec![]);
        let c = r.extract_constants_from_head().expect("all-const head");
        assert_eq!(
            c,
            vec![
                Constant::new(DataType::IntLit, "42"),
                Constant::new(DataType::String, "hello"),
            ]
        );
    }

    /// A head argument that is not a bare constant (a variable or an
    /// arithmetic expression with operators) must yield `GroundRuleNotConst`,
    /// not a panic.
    fn assert_head_arg_rejected(invalid: HeadArg) {
        let head = Head::new(
            "invalid".into(),
            vec![head_const(Constant::new(DataType::IntLit, "1")), invalid],
        );
        let err = FlowLogRule::new(head, vec![])
            .extract_constants_from_head()
            .expect_err("non-constant head arg must be rejected");
        assert!(
            matches!(err, ParseError::GroundRuleNotConst { .. }),
            "expected GroundRuleNotConst, got {err:?}"
        );
    }

    #[test]
    fn extract_constants_rejects_var() {
        assert_head_arg_rejected(HeadArg::Var("X".into()));
    }

    /// Multi-head rules and body disjunctions expand by cross-product:
    /// one rule per (head, body) pair.
    #[test]
    fn multi_head_and_disjunction_expand_by_cross_product() {
        let rules = FlowLogRule::expand_from_parsed_rule(
            parse_pair(Rule::rule, "h1(X), h2(X) :- ( a(X) ; b(X) )."),
            FileId::new(0),
        )
        .expect("expansion succeeds");
        let shapes: Vec<String> = rules.iter().map(|r| r.to_string()).collect();
        assert_eq!(
            shapes,
            [
                "h1(X) :- a(X).",
                "h1(X) :- b(X).",
                "h2(X) :- a(X).",
                "h2(X) :- b(X).",
            ]
        );
    }

    /// A disjunction arm may itself be a conjunction: `(a, b ; c, d)` expands
    /// to one rule per arm, each keeping its full comma-separated body.
    #[test]
    fn disjunction_arm_can_be_a_conjunction() {
        let rules = FlowLogRule::expand_from_parsed_rule(
            parse_pair(Rule::rule, "r(X) :- ( a(X), b(X) ; c(X), d(X) )."),
            FileId::new(0),
        )
        .expect("expansion succeeds");
        assert_eq!(rules.len(), 2);
        let bodies: Vec<Vec<&str>> = rules
            .iter()
            .map(|r| r.rhs().iter().map(|p| p.name()).collect())
            .collect();
        assert!(bodies.contains(&vec!["a", "b"]));
        assert!(bodies.contains(&vec!["c", "d"]));
    }

    /// Two body disjunctions cross-multiply: `(a ; b), (c ; d)` expands to the
    /// four combinations.
    #[test]
    fn disjunction_cross_product_preserves_source_order() {
        let rules = FlowLogRule::expand_from_parsed_rule(
            parse_pair(Rule::rule, "r(X) :- ( a(X) ; b(X) ), ( c(X) ; d(X) )."),
            FileId::new(0),
        )
        .expect("expansion succeeds");
        let bodies: Vec<(&str, &str)> = rules
            .iter()
            .map(|r| (r.rhs()[0].name(), r.rhs()[1].name()))
            .collect();
        assert_eq!(bodies, [("a", "c"), ("a", "d"), ("b", "c"), ("b", "d")]);
    }

    #[test]
    fn nested_conjunctions_keep_each_predicate_once_in_source_order() {
        let source = format!(
            "{}middle(x){}",
            "before(x), (".repeat(200),
            "), after(x)".repeat(200),
        );
        let bodies = expand_bodies(Node::new(
            parse_pair(Rule::rule_bodies, &source),
            FileId::new(0),
        ))
        .unwrap();
        assert_eq!(bodies.len(), 1);
        let body = &bodies[0];
        assert_eq!(body.len(), 401);
        assert!(
            body[..200]
                .iter()
                .all(|predicate| predicate.name() == "before")
        );
        assert_eq!(body[200].name(), "middle");
        assert!(
            body[201..]
                .iter()
                .all(|predicate| predicate.name() == "after")
        );
    }

    #[test]
    fn nested_disjunctions_preserve_all_alternatives() {
        let source = format!("{}last(x){}", "first(x); (".repeat(200), ")".repeat(200));
        let bodies = expand_bodies(Node::new(
            parse_pair(Rule::rule_bodies, &source),
            FileId::new(0),
        ))
        .unwrap();
        assert_eq!(bodies.len(), 201);
        assert!(bodies.iter().all(|body| body.len() == 1));
        assert!(bodies[..200].iter().all(|body| body[0].name() == "first"));
        assert_eq!(bodies[200][0].name(), "last");
    }

    #[test]
    fn redundant_body_groups_preserve_predicates_and_source_spans() {
        let body = "Edge(x), !Other(x), x > 1";
        let source = format!("{}{body}{}", "(".repeat(200), ")".repeat(200));
        let bodies = expand_bodies(Node::new(
            parse_pair(Rule::rule_bodies, &source),
            FileId::new(0),
        ))
        .unwrap();
        assert_eq!(bodies.len(), 1);
        let predicates = &bodies[0];
        assert_eq!(
            predicates
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>(),
            ["Edge(x)", "!Other(x)", "x > 1"]
        );
        let spans: Vec<_> = predicates
            .iter()
            .map(|predicate| {
                let span = match predicate {
                    Predicate::PositiveAtom(atom) | Predicate::NegativeAtom(atom) => atom.span(),
                    Predicate::Compare(expr) => expr.span(),
                    Predicate::Aggregate(aggregate) => aggregate.span(),
                };
                &source[span.range()]
            })
            .collect();
        assert_eq!(spans, ["Edge(x)", "Other(x)", "x > 1"]);
    }

    #[test]
    fn surrounding_predicates_are_preserved_in_each_group_alternative() {
        let bodies = expand_bodies(Node::new(
            parse_pair(
                Rule::rule_bodies,
                "First(x), (Edge(x), (x + 1) > 2; Other(x)), !Last(x)",
            ),
            FileId::new(0),
        ))
        .unwrap();
        let shapes: Vec<Vec<_>> = bodies
            .iter()
            .map(|body| body.iter().map(ToString::to_string).collect())
            .collect();
        assert_eq!(
            shapes,
            [
                vec!["First(x)", "Edge(x)", "(x + 1) > 2", "!Last(x)"],
                vec!["First(x)", "Other(x)", "!Last(x)"],
            ]
        );
    }

    #[rstest]
    #[case("(Edge(x),)")]
    #[case("((Edge(x),))")]
    fn trailing_comma_is_not_a_condition_group(#[case] source: &str) {
        assert_err!(
            expand_bodies(Node::new(
                parse_pair(Rule::rule_bodies, source),
                FileId::new(0),
            )),
            ParseError::Syntax { span, message }
                if &source[span.range()] == ","
                    && message == "a condition group cannot end with a comma"
        );
    }

    #[rstest]
    #[case("((Edge(x)) + 1)")]
    #[case("(1 + (Edge(x)))")]
    fn arithmetic_around_a_group_is_not_discarded(#[case] source: &str) {
        assert_err!(
            expand_bodies(Node::new(
                parse_pair(Rule::rule_bodies, source),
                FileId::new(0),
            )),
            ParseError::Syntax { span, .. }
                if source[span.range()] == source[1..source.len() - 1]
        );
    }

    /// A `.plan` is one parenthesized order; a version prefix or a second
    /// order is a syntax error.
    #[rstest]
    #[case::version_prefix(".plan 1:(3, 1, 2)")]
    #[case::second_order(".plan (3, 1, 2), (2, 3, 1)")]
    fn plan_with_version_prefix_or_second_order_is_rejected(#[case] plan: &str) {
        // `main_grammar` demands end of input; a bare `rule` parse would
        // stop before the hint and leave it unread.
        let source = format!(
            ".decl h(x: number) .decl a(x: number) .decl b(x: number) .decl c(x: number) \
             h(X) :- a(X), b(X), c(X).\n{plan}"
        );
        assert!(FlowLogParser::parse(Rule::main_grammar, &source).is_err());
    }

    /// Display round-trips the source, joining predicates with `, ` and
    /// closing with `.`.
    #[test]
    fn display_round_trips_source() {
        assert_eq!(
            parse_rule("h(X) :- a(X), !b(X), X < y.").to_string(),
            "h(X) :- a(X), !b(X), X < y."
        );
    }

    // --- Aggregate hoisting ---

    fn rendered_body(rule: &FlowLogRule) -> Vec<String> {
        rule.rhs().iter().map(ToString::to_string).collect()
    }

    /// A body aggregate binds a fresh variable just before the comparison it
    /// came from, which then reads that variable.
    #[test]
    fn a_body_aggregate_is_bound_before_its_comparison() {
        let rule = parse_rule("R(x, c) :- A(x), c = count : B(x, _).");
        assert_eq!(
            rendered_body(&rule),
            ["A(x)", "@agg_0 = count : { B(x, _) }", "c = @agg_0"]
        );
    }

    /// A head aggregate binds a fresh variable at the end of the body, and
    /// the head reads that variable in its place.
    #[test]
    fn a_head_aggregate_is_bound_at_the_end_of_the_body() {
        let rule = parse_rule("R(x, sum y : B(x, y)) :- A(x), x > 0.");
        assert_eq!(rule.head().to_string(), "r(x, @agg_0)");
        assert_eq!(
            rendered_body(&rule),
            ["A(x)", "x > 0", "@agg_0 = sum y : { B(x, y) }"]
        );
    }

    /// Fresh variables number the body's aggregates in source order, then
    /// the head's, and restart for each rule a clause expands to.
    #[test]
    fn fresh_aggregate_variables_number_body_then_head_per_rule() {
        let rules = FlowLogRule::expand_from_parsed_rule(
            parse_pair(
                Rule::rule,
                "H(count : C(_)), G(1) :- A(x), x < count : B(_) + 1.",
            ),
            FileId::new(0),
        )
        .unwrap();
        let rendered: Vec<String> = rules.iter().map(ToString::to_string).collect();
        assert_eq!(
            rendered,
            [
                "h(@agg_1) :- A(x), @agg_0 = count : { B(_) }, x < @agg_0 + 1, \
                 @agg_1 = count : { C(_) }.",
                "g(1) :- A(x), @agg_0 = count : { B(_) }, x < @agg_0 + 1.",
            ]
        );
    }

    /// A pattern in a positive atom keeps the variables, constants and
    /// `_` among its arguments, in an aggregate's braces and in a pattern
    /// among the arguments too.
    #[test]
    fn a_pattern_in_a_positive_atom_stays_in_it() {
        let rule =
            parse_rule("H(x, c) :- A($Cst(x), $Pair(_, 3)), c = count : { C($Two($Cst(x), _)) }.");
        assert_eq!(
            rule.to_string(),
            "h(x, c) :- A($Cst(x), $Pair(_, 3)), \
             @agg_0 = count : { C($Two($Cst(x), _)) }, c = @agg_0."
        );
    }

    /// Any other argument of a pattern is a value its field equals: a
    /// variable takes its place in the pattern, and a comparison just after
    /// the atom holds the value. One that is an aggregate, whose variable
    /// stands alone once it is hoisted, is no exception.
    // Cases: rule, with its values hoisted.
    #[rstest]
    #[case::arithmetic(
        "H(x) :- A(x, $Cst(x + 1)), x > 0.",
        "h(x) :- A(x, $Cst(@pat_0)), @pat_0 = x + 1, x > 0."
    )]
    #[case::a_cast(
        "H(x) :- A(_, $Cst(as(x, int32))).",
        "h(x) :- A(_, $Cst(@pat_0)), @pat_0 = as(x, int32)."
    )]
    #[case::an_aggregate(
        "H(x) :- A(x, $Cst(count : { B(y) })).",
        "h(x) :- @agg_0 = count : { B(y) }, A(x, $Cst(@pat_0)), @pat_0 = @agg_0."
    )]
    #[case::in_a_pattern_in_the_pattern(
        "H(x) :- A(x, $Two($Cst(x + 1), $Cst(x + 2))).",
        "h(x) :- A(x, $Two($Cst(@pat_0), $Cst(@pat_1))), @pat_0 = x + 1, @pat_1 = x + 2."
    )]
    #[case::in_the_braces_of_an_aggregate(
        "H(c) :- c = count : { B(x), A(_, $Cst(x + 1)) }.",
        "h(c) :- @agg_0 = count : { B(x), A(_, $Cst(@pat_0)), @pat_0 = x + 1 }, c = @agg_0."
    )]
    fn a_value_in_a_pattern_moves_out_of_the_atom(#[case] rule: &str, #[case] expected: &str) {
        assert_eq!(parse_rule(rule).to_string(), expected);
    }

    /// The comparison that holds a hoisted value is located at that value,
    /// for an error in it to point there.
    // Cases: rule, source the comparison is located at.
    #[rstest]
    #[case::arithmetic("H(x) :- A(x, $Pair(_, x + 1)).", "x + 1")]
    #[case::an_aggregate("H(x) :- A(x, $Cst(count : { B(y) })).", "count : { B(y) }")]
    #[case::in_a_pattern_in_the_pattern("H(x) :- A(x, $Two($Cst(x + 1), _)).", "x + 1")]
    #[case::a_variant_in_a_negated_atom("H(y) :- B(y), !A($Pair(3, y)).", "$Pair(3, y)")]
    fn a_hoisted_value_keeps_its_location(#[case] rule: &str, #[case] expected: &str) {
        let parsed = parse_rule(rule);
        let Some(Predicate::Compare(comparison)) = parsed.rhs().last() else {
            panic!("expected a comparison at the end of {parsed}");
        };
        assert_eq!(&rule[comparison.span().range()], expected);
    }

    /// Under a negation a variant is a value to look up: all of it leaves
    /// the atom, and a `_` in it is a variable like any other, for
    /// validation to find unbound.
    #[test]
    fn a_variant_in_a_negated_atom_moves_out_of_it() {
        let rule = parse_rule("H(y) :- B(y), !A($Pair(_, y)).");
        assert_eq!(
            rule.to_string(),
            "h(y) :- B(y), !A(@pat_0), @pat_0 = $Pair(_, y)."
        );
        assert_eq!(
            rule.rhs()[2].vars(),
            HashSet::from([
                &Variable::Pattern(0),
                &Variable::Anonymous(0),
                &Variable::from("y"),
            ])
        );
    }

    /// A `_` that is an argument of a pattern in a positive atom names
    /// nothing, as one that is the atom's own argument: the atom holds no
    /// variable for it.
    // Cases: rule.
    #[rstest]
    #[case::an_argument("H(y) :- A($Pair(_, y)).")]
    #[case::of_a_pattern_in_the_pattern("H(y) :- A($Two($Pair(_, y), _)).")]
    #[case::in_the_braces_of_an_aggregate("H(c) :- c = count : { A($Pair(_, y)) }.")]
    fn a_placeholder_argument_of_a_pattern_in_a_positive_atom_is_not_named(#[case] rule: &str) {
        let rule = parse_rule(rule);
        let vars: Vec<String> = rule.body_atoms()[0]
            .vars()
            .map(ToString::to_string)
            .collect();
        assert_eq!(vars, ["y"]);
    }

    /// A name belongs to the outermost place that uses it outside the
    /// aggregates that place holds. One that belongs to an aggregate is
    /// shown as `name#scope`.
    // Cases: rule, the variables of its atoms in source order.
    #[rstest]
    #[case::in_siblings("H(a, b) :- a = count : N(n), b = count : M(n).", &["n#0", "n#1"])]
    #[case::in_a_pattern(
        "H(a, b) :- a = count : A($Cst(n)), b = count : M(n).",
        &["n#0", "n#1"]
    )]
    #[case::in_an_atom_of_the_rule(
        "H(a, b) :- K(n), a = count : N(n), b = count : M(n).",
        &["n", "n", "n"]
    )]
    #[case::in_a_comparison_of_the_rule("H(a) :- a = count : N(n), n > 3.", &["n"])]
    #[case::in_the_head("H(a, n) :- a = count : N(n).", &["n"])]
    #[case::in_an_aggregate_and_one_it_holds(
        "H(a, b) :- a = count : { A(x), sum w : B(x, w) > 0 }, b = count : C(x).",
        &["x#0", "x#0", "w#1", "x#2"]
    )]
    #[case::in_the_target_around_an_aggregate(
        "H(a) :- a = sum x + count : B(x) : A(x).",
        &["x#0", "x#0"]
    )]
    #[case::in_siblings_an_aggregate_holds(
        "H(a) :- a = count : { A(x), count : B(y) > count : C(y) }.",
        &["x#0", "y#1", "y#2"]
    )]
    fn a_name_belongs_to_the_outermost_place_that_uses_it(
        #[case] rule: &str,
        #[case] expected: &[&str],
    ) {
        let rule = parse_rule(rule);
        let atoms = rule.body_atoms();
        let vars: Vec<String> = atoms
            .iter()
            .flat_map(|atom| atom.vars())
            .map(|var| match var {
                Variable::Local { name, scope } => format!("{name}#{scope}"),
                Variable::Named(_)
                | Variable::Anonymous(_)
                | Variable::Pattern(_)
                | Variable::Aggregate(_)
                | Variable::AggregateTarget(_)
                | Variable::EquijoinKey(_) => var.to_string(),
            })
            .collect();
        assert_eq!(vars, expected);
    }

    /// An aggregate inside another is bound in that one's body: just before
    /// the comparison it came from, or at the end for the target. The outer
    /// aggregate is numbered first.
    // Cases: rule, rendered body.
    #[rstest]
    #[case(
        "R(c) :- c = count : { D(d), sum w : E(d, w) > 2 }.",
        ["@agg_0 = count : { D(d), @agg_1 = sum w : { E(d, w) }, @agg_1 > 2 }", "c = @agg_0"]
    )]
    #[case(
        "R(s) :- s = sum count : E(d, _) : D(d).",
        ["@agg_0 = sum @agg_1 : { D(d), @agg_1 = count : { E(d, _) } }", "s = @agg_0"]
    )]
    fn a_nested_aggregate_is_bound_in_the_enclosing_body(
        #[case] rule: &str,
        #[case] expected: [&str; 2],
    ) {
        assert_eq!(rendered_body(&parse_rule(rule)), expected);
    }

    /// Hoisting names the aggregate's variable; type checking, not lowering,
    /// pins its type.
    #[test]
    fn a_hoisted_aggregate_names_its_variable_but_not_its_type() {
        let rule = parse_rule("R(x, c) :- A(x), c = count : B(x, _).");
        let Predicate::Aggregate(aggregate) = &rule.rhs()[1] else {
            panic!("expected an aggregate binding, got {}", rule.rhs()[1]);
        };
        assert_eq!(
            (aggregate.var(), aggregate.var_type()),
            (Some(&Variable::Aggregate(0)), None)
        );
    }

    /// Atoms inside an aggregate are body atoms too, after the rule's own.
    #[test]
    fn body_atoms_include_those_inside_aggregates() {
        let rule = parse_rule("R(x, c) :- A(x), c = count : { B(x, y), C(y) }, !D(x).");
        let names: Vec<&str> = rule.body_atoms().iter().map(|a| a.name()).collect();
        assert_eq!(names, ["a", "b", "c", "d"]);
    }

    /// An aggregate's variable is bound; its body's variables are not bound
    /// by the rule.
    #[test]
    fn bound_vars_include_aggregate_variables_but_not_their_bodies() {
        let rule = parse_rule("R(x, c) :- A(x), c = count : { B(x, y) }.");
        let mut bound: Vec<String> = rule
            .bound_vars()
            .into_iter()
            .map(ToString::to_string)
            .collect();
        bound.sort_unstable();
        assert_eq!(bound, ["@agg_0", "x"]);
    }

    // --- Placeholder naming ---

    /// Each `_` is its own variable, numbered in source order, the body
    /// before the head and an aggregate's target before its body; it still
    /// prints as `_`.
    #[test]
    fn placeholders_become_anonymous_variables() {
        let rule =
            parse_rule("R((x, _)) :- A(x, _), (_, y) = p, c = count : { B(_, z), (_,) = q }.");
        let mut vars: Vec<&Variable> = rule
            .rhs()
            .iter()
            .flat_map(|predicate| match predicate {
                Predicate::Compare(cmp) => cmp.vars_set().into_iter().collect(),
                Predicate::Aggregate(aggregate) => aggregate.vars().into_iter().collect(),
                Predicate::PositiveAtom(_) | Predicate::NegativeAtom(_) => vec![],
            })
            .collect();
        vars.sort_unstable();
        vars.dedup();
        let local = |name: &str| Variable::Local {
            name: name.to_string(),
            scope: 0,
        };
        assert_eq!(
            vars,
            [
                &Variable::from("c"),
                &Variable::from("p"),
                &Variable::from("y"),
                &local("q"),
                &local("z"),
                &Variable::Anonymous(0),
                &Variable::Anonymous(1),
                &Variable::Aggregate(0),
            ]
        );
        assert_eq!(
            rule.to_string(),
            "r((x, _)) :- A(x, _), (_, y) = p, @agg_0 = count : { B(_, z), (_,) = q }, c = @agg_0."
        );
    }

    // --- Tuple equality splitting ---

    /// An equality of two tuple literals is one equality per field, nested
    /// literals in turn, a `_` being a variable like any other; an
    /// aggregate's body is split like the rule's.
    // Cases: rule, body.
    #[rstest]
    #[case("R(a) :- A(x, y), (a, _) = (x, y).", &["A(x, y)", "a = x", "_ = y"])]
    #[case("R(a) :- A(x, y), (a, b) = (x, y).", &["A(x, y)", "a = x", "b = y"])]
    #[case(
        "R(a, c) :- A(x, y), ((a, _), c) = ((x, y), y).",
        &["A(x, y)", "a = x", "_ = y", "c = y"]
    )]
    #[case(
        "R(n) :- n = count : { A(x, y), (a, b) = (x, y) }.",
        &["@agg_0 = count : { A(x, y), a = x, b = y }", "n = @agg_0"]
    )]
    fn tuple_literal_equalities_split_field_by_field(#[case] rule: &str, #[case] body: &[&str]) {
        assert_eq!(rendered_body(&parse_rule(rule)), body);
    }

    #[test]
    fn tuple_literals_of_different_widths_are_rejected() {
        let pair = parse_pair(Rule::rule, "R(a) :- A(x, y), (a, b, c) = (x, y).");
        assert_err!(
            FlowLogRule::expand_from_parsed_rule(pair, FileId::new(0)),
            ParseError::TupleDestructure { .. }
        );
    }

    // --- Unit ---

    /// A body that only tests reads the unit before its tests; one that
    /// reads rows has no unit to read.
    // Cases: rule, the rule with the unit (`None`: reads rows).
    #[rstest]
    #[case::negated_nullary_atom("M(0) :- !On().", Some("m(0) :- @unit(), !On()."))]
    #[case::comparison(r#"M(0) :- "a" < "b"."#, Some(r#"m(0) :- @unit(), "a" < "b"."#))]
    #[case::positive_atom("M(0) :- B(_, _), !On().", None)]
    #[case::aggregate("M(0) :- n = count : { B(_, _) }, n > 1.", None)]
    fn a_body_without_rows_reads_the_unit(#[case] rule: &str, #[case] expected: Option<&str>) {
        let reading = parse_rule(rule).to_unit_reading();

        assert_eq!(
            reading.as_ref().map(ToString::to_string).as_deref(),
            expected
        );
    }

    #[test]
    fn a_rule_reading_the_unit_keeps_its_span() {
        let rule = parse_rule("M(0) :- !On().");
        let Some(reading) = rule.to_unit_reading() else {
            panic!("a body of only a negation reads the unit");
        };

        assert_eq!(reading.span(), rule.span());
    }
}
