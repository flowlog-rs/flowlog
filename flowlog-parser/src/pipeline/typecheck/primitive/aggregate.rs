//! Bind the variable of each aggregate of a rule to the type of its value.
//!
//! A count, a mean, or a sum of literals has no width of its own: like a
//! literal, it takes the one its uses ask of it. A width asked of one
//! variable is asked of every other that has to agree with it, in whatever
//! order the rule writes them, so [`bind_aggregate_vars`] follows every ask
//! through the whole rule before a default fills what nothing asks for.
//! [`collect_use_sites`] finds where the rule uses each variable, and
//! [`WidthSearch`] what the uses of one variable ask.
//! [`bind_aggregate_vars_for_value`] does the same for the check of a value
//! that the rule does not read.

use std::collections::HashMap;
use std::collections::HashSet;

use crate::AggregateExpr;
use crate::AggregationOperator;
use crate::Arithmetic;
use crate::AtomArg;
use crate::ComparisonExpr;
use crate::DataType;
use crate::Factor;
use crate::FlowLogRule;
use crate::HeadArg;
use crate::ParseError;
use crate::Predicate;
use crate::Variable;
use crate::VariantExpr;
use crate::error::grammar_bug;
use crate::pipeline::typecheck::env::PrimitiveEnv;
use crate::pipeline::typecheck::env::UdfSigs;
use crate::pipeline::typecheck::primitive::Bindings;
use crate::pipeline::typecheck::primitive::atom::declared_columns;
use crate::pipeline::typecheck::primitive::expr::infer_expr;
use crate::pipeline::typecheck::primitive::expr::infer_factor;

// =============================================================================
// Binding
// =============================================================================

/// Binds the variable of each aggregate in `rule`, nested ones included, to
/// the type of its value, given the variables its atoms bind. A variable
/// stays unbound when its aggregate's target has no type: the target reads a
/// variable nothing binds, or the aggregate itself.
///
/// Two uses that ask for different widths are no error here: the variable
/// takes the first, and the other fails where the rule is checked against
/// `bindings`.
pub(super) fn bind_aggregate_vars(
    rule: &FlowLogRule,
    env: &PrimitiveEnv,
    bindings: &mut Bindings,
) -> Result<(), ParseError> {
    let aggregates = collect_aggregates(rule.rhs())?;
    let sites = collect_use_sites(rule, env)?;
    let no_value = UseSites::new();
    bind_asked_widths(&aggregates, &sites, &no_value, env, bindings)?;
    bind_default_widths(&aggregates, &sites, &no_value, env, bindings)
}

/// Binds the variable of each aggregate in `body` that the check of `value`
/// depends on ([`agreeing_with`]), as [`bind_aggregate_vars`] does. `value`
/// is an expression that the rule of `body` does not read. A variable takes
/// the width that `body` asks of it, else the one that `value` asks, else
/// its default. Returns the types before the defaults.
// The head asks nothing here. Each head of a written rule is a rule of its
// own, and a value may be meant for another: in
// `A(c), B(t) :- c = count : R(_), t = as(c, int64).` the column of `A`
// holds the count at a width of its own. The body is what the two share.
pub(super) fn bind_aggregate_vars_for_value(
    body: &[Predicate],
    value: &Arithmetic,
    env: &PrimitiveEnv,
    bindings: &mut Bindings,
) -> Result<Bindings, ParseError> {
    let mut sites = UseSites::new();
    push_use_sites(body, env, &mut sites)?;
    let aggregates = agreeing_with(value, &sites, collect_aggregates(body)?);
    let value_sites = collect_value_use_sites(value);
    bind_asked_widths(&aggregates, &sites, &value_sites, env, bindings)?;
    let asked = bindings.clone();
    bind_default_widths(&aggregates, &sites, &value_sites, env, bindings)?;
    Ok(asked)
}

/// Follows every width asked for until nothing changes: at `sites` before
/// `value_sites`, those in a value that the rule does not read.
fn bind_asked_widths(
    aggregates: &[Bound],
    sites: &UseSites,
    value_sites: &UseSites,
    env: &PrimitiveEnv,
    bindings: &mut Bindings,
) -> Result<(), ParseError> {
    // A step runs only when those before it have nothing left to add. Uses
    // are followed one at a time, so that an aggregate and its target, which
    // the first step keeps in agreement, never each take a width from a use
    // of their own. This ends, as a step that adds something gives a
    // variable its literal type or turns that into a concrete one.
    loop {
        let progressed = bind_from_targets(aggregates, env, bindings)?
            || bind_from_use(aggregates, sites, env, bindings)?
            || bind_from_use(aggregates, value_sites, env, bindings)?;
        if !progressed {
            return Ok(());
        }
    }
}

/// Binds each variable that [`bind_asked_widths`] left at a literal type to
/// a default width, one at a time, each followed like a width asked for.
fn bind_default_widths(
    aggregates: &[Bound],
    sites: &UseSites,
    value_sites: &UseSites,
    env: &PrimitiveEnv,
    bindings: &mut Bindings,
) -> Result<(), ParseError> {
    while bind_default(aggregates, bindings) {
        bind_asked_widths(aggregates, sites, value_sites, env, bindings)?;
    }
    Ok(())
}

/// An aggregate of a rule's body, the variable it binds, and the aggregate
/// whose body it is in, if any.
struct Bound<'rule> {
    aggregate: &'rule AggregateExpr,
    var: &'rule Variable,
    enclosing: Option<&'rule AggregateExpr>,
}

/// Every aggregate of `body` in written order, each before those nested in
/// it.
fn collect_aggregates(body: &[Predicate]) -> Result<Vec<Bound<'_>>, ParseError> {
    let mut aggregates = Vec::new();
    push_aggregates(body, None, &mut aggregates)?;
    Ok(aggregates)
}

/// [`collect_aggregates`] onto `out`, for the body of `enclosing`.
fn push_aggregates<'rule>(
    body: &'rule [Predicate],
    enclosing: Option<&'rule AggregateExpr>,
    out: &mut Vec<Bound<'rule>>,
) -> Result<(), ParseError> {
    for predicate in body {
        let Predicate::Aggregate(aggregate) = predicate else {
            continue;
        };
        let Some(var) = aggregate.var() else {
            return Err(grammar_bug(format!(
                "aggregate `{aggregate}` in a rule body binds no variable"
            )));
        };
        out.push(Bound {
            aggregate,
            var,
            enclosing,
        });
        push_aggregates(aggregate.body(), Some(aggregate), out)?;
    }
    Ok(())
}

/// Those of `aggregates` that the check of `value` depends on, in their
/// order: each whose variable `value` reads, and each that has to agree
/// with one kept. Two aggregates have to agree when a use site holds the
/// variables of both, or the target of one reads the variable of the other.
/// The rest take their widths whatever `value` asks, and `value` reads none
/// of them.
// Settling every aggregate of the rule for each value takes time in the
// product of the two, and a rule may have many of each.
fn agreeing_with<'rule>(
    value: &'rule Arithmetic,
    sites: &UseSites<'rule>,
    mut aggregates: Vec<Bound<'rule>>,
) -> Vec<Bound<'rule>> {
    // For the variable of each aggregate, the variables its target reads
    // and those of the aggregates whose target reads it.
    let mut by_target: HashMap<&Variable, Vec<&Variable>> = aggregates
        .iter()
        .map(|bound| (bound.var, Vec::new()))
        .collect();
    for bound in &aggregates {
        let Some(target) = bound.aggregate.target() else {
            continue;
        };
        for var in target.vars_set() {
            if let Some(agreeing) = by_target.get_mut(var) {
                agreeing.push(bound.var);
            }
            by_target.entry(bound.var).or_default().push(var);
        }
    }
    let mut reached = value.vars_set();
    let mut pending: Vec<&Variable> = reached.iter().copied().collect();
    while let Some(var) = pending.pop() {
        // Any other variable has its type from an atom, and passes on no
        // width.
        let Some(through_target) = by_target.get(var) else {
            continue;
        };
        let at_sites = sites.get(var).into_iter().flatten();
        let agreeing = at_sites
            .flat_map(|site| site.vars())
            .chain(through_target.iter().copied());
        for other in agreeing {
            if reached.insert(other) {
                pending.push(other);
            }
        }
    }
    aggregates.retain(|bound| reached.contains(bound.var));
    aggregates
}

/// The literal type `var` is bound to, if it has yet to take a width.
#[must_use]
fn open_type(var: &Variable, bindings: &Bindings) -> Option<DataType> {
    bindings
        .get(var)
        .map(|(ty, _)| ty)
        .filter(|ty| ty.is_literal())
        .cloned()
}

/// Binds what the targets of `aggregates` say: an aggregate's variable to the
/// type its target gives it ([`infer_aggregate`]), and, once the variable has
/// a width, the variables of a target still without one to that width.
/// Returns `true` if it bound any.
fn bind_from_targets(
    aggregates: &[Bound],
    env: &PrimitiveEnv,
    bindings: &mut Bindings,
) -> Result<bool, ParseError> {
    let mut progressed = false;
    for bound in aggregates {
        let Some(inferred) = infer_aggregate(bound.aggregate, bindings, &env.udfs)? else {
            continue;
        };
        let current = bindings.get(bound.var).map(|(ty, _)| ty);
        if let Some(width) = current.filter(|ty| !ty.is_literal()).cloned() {
            // A target of a literal type holds only literals and open
            // variables, all of one width: a call, a cast, or any other
            // variable would have given it a concrete type.
            let target = answered_target(bound.aggregate).filter(|_| inferred.is_literal());
            let read = target.into_iter().flat_map(Arithmetic::vars);
            for var in read {
                if let Some((ty, _)) = bindings.get_mut(var)
                    && ty.is_literal()
                {
                    *ty = width.clone();
                    progressed = true;
                }
            }
        } else if current != Some(&inferred) {
            bindings.insert(bound.var.clone(), (inferred, bound.aggregate.span()));
            progressed = true;
        }
    }
    Ok(progressed)
}

/// Infers the type of `aggregate`'s value. `count` answers an integer and
/// `mean` a float, each of a width its uses pick, like a literal; the other
/// operators answer in their target's type, which is that of a literal when
/// the target holds nothing of a width. `None` where [`infer_expr`] gives
/// the target none.
fn infer_aggregate(
    aggregate: &AggregateExpr,
    bindings: &Bindings,
    udfs: &UdfSigs,
) -> Result<Option<DataType>, ParseError> {
    let op = aggregate.operator();
    let target = match (op, aggregate.target()) {
        (AggregationOperator::Count, _) => return Ok(Some(DataType::IntLit)),
        (_, Some(target)) => target,
        (_, None) => {
            return Err(grammar_bug(format!(
                "`{op}` aggregate without a target survived lowering"
            )));
        }
    };
    let Some(ty) = infer_expr(target, bindings, udfs)? else {
        return Ok(None);
    };
    if !ty.defaulted().is_numeric() {
        return Err(ParseError::AggregationInputNotNumeric {
            span: aggregate.span(),
            op,
            ty: ty.defaulted(),
        });
    }
    Ok(Some(match op {
        AggregationOperator::Mean => DataType::FloatLit,
        AggregationOperator::Count
        | AggregationOperator::Sum
        | AggregationOperator::Min
        | AggregationOperator::Max => ty,
    }))
}

/// The target whose type `aggregate` answers in, if there is one: a `count`
/// and a `mean` answer in a type of their own.
#[must_use]
fn answered_target(aggregate: &AggregateExpr) -> Option<&Arithmetic> {
    match aggregate.operator() {
        AggregationOperator::Count | AggregationOperator::Mean => None,
        AggregationOperator::Sum | AggregationOperator::Min | AggregationOperator::Max => {
            aggregate.target()
        }
    }
}

/// Binds the first of `aggregates` still without a width that one of its
/// use sites asks one of. Returns `true` if it bound one.
fn bind_from_use(
    aggregates: &[Bound],
    sites: &UseSites,
    env: &PrimitiveEnv,
    bindings: &mut Bindings,
) -> Result<bool, ParseError> {
    for bound in aggregates {
        let Some(kind) = open_type(bound.var, bindings) else {
            continue;
        };
        let Some(var_sites) = sites.get(bound.var) else {
            continue;
        };
        let search = WidthSearch {
            var: bound.var,
            kind,
            env,
            bindings,
        };
        if let Some(width) = search.ask_sites(var_sites)? {
            bindings.insert(bound.var.clone(), (width, bound.aggregate.span()));
            return Ok(true);
        }
    }
    Ok(false)
}

/// Binds the first of `aggregates` still without a width to its default.
/// Returns `true` if it bound one.
// The first, as two floats that have to agree may differ in their defaults:
// of a mean and a sum of literals, the one written first decides.
fn bind_default(aggregates: &[Bound], bindings: &mut Bindings) -> bool {
    for bound in aggregates {
        if let Some(kind) = open_type(bound.var, bindings) {
            let width = default_type(bound, &kind, bindings);
            bindings.insert(bound.var.clone(), (width, bound.aggregate.span()));
            return true;
        }
    }
    false
}

/// The type of `bound`, an aggregate of literal `kind` that no use asks a
/// width of: that of the aggregate around it, when the target of that one
/// reads it and it fits; else `float64` for a `mean`, and the kind's default
/// for every other operator.
#[must_use]
fn default_type(bound: &Bound, kind: &DataType, bindings: &Bindings) -> DataType {
    let enclosing_type: Option<&DataType> = bound
        .enclosing
        .filter(|enclosing| {
            enclosing
                .target()
                .is_some_and(|target| target.vars().contains(&bound.var))
        })
        .and_then(AggregateExpr::var)
        .and_then(|var| bindings.get(var))
        .map(|(ty, _)| ty)
        .filter(|ty| kind.fits(ty));
    match (enclosing_type, bound.aggregate.operator()) {
        (Some(ty), _) => ty.clone(),
        (None, AggregationOperator::Mean) => DataType::Float64,
        (
            None,
            AggregationOperator::Count
            | AggregationOperator::Sum
            | AggregationOperator::Min
            | AggregationOperator::Max,
        ) => kind.defaulted(),
    }
}

// =============================================================================
// Use sites
// =============================================================================

/// A place where a rule uses a variable, and holds it to a type.
#[derive(Clone, Copy)]
enum UseSite<'rule> {
    /// An argument of the head or of an atom, in a column of this type.
    Column(&'rule DataType),
    /// A comparison the variable is in.
    Comparison(&'rule ComparisonExpr),
    /// An expression the variable is in, and the type of the place `expr`
    /// stands in: its column for an argument of the head, none for the
    /// target of an aggregate or a value that the rule does not read.
    Expr {
        expr: &'rule Arithmetic,
        place: Option<&'rule DataType>,
    },
}

impl<'rule> UseSite<'rule> {
    /// The variables whose types the site holds to one another: none for
    /// a column, which has a type of its own.
    #[must_use]
    fn vars(self) -> HashSet<&'rule Variable> {
        match self {
            Self::Column(_) => HashSet::new(),
            Self::Comparison(comparison) => comparison.vars_set(),
            Self::Expr { expr, .. } => expr.vars_set(),
        }
    }
}

/// The use sites of each variable of a rule, in the order the rule writes
/// them: the head's, then the body's, an aggregate's target before its body.
type UseSites<'rule> = HashMap<&'rule Variable, Vec<UseSite<'rule>>>;

/// Collects the use sites of every variable of `rule`.
// Collected once, so that asking the sites of one variable takes time in
// their number, not in the size of the rule: every aggregate still without
// a width is asked again after each width found.
fn collect_use_sites<'rule>(
    rule: &'rule FlowLogRule,
    env: &'rule PrimitiveEnv,
) -> Result<UseSites<'rule>, ParseError> {
    let head = rule.head();
    let Some(columns) = env.decls.get(head.name()) else {
        return Err(grammar_bug(format!(
            "head relation `{}` not declared",
            head.name()
        )));
    };
    let mut sites = UseSites::new();
    let typed_args = head.head_arguments().iter().zip(columns);
    for (arg, column) in typed_args {
        match arg {
            HeadArg::Var(var) => {
                sites.entry(var).or_default().push(UseSite::Column(column));
            }
            HeadArg::Arith(expr) => {
                let place = Some(column);
                for var in expr.vars_set() {
                    let site = UseSite::Expr { expr, place };
                    sites.entry(var).or_default().push(site);
                }
            }
        }
    }
    push_use_sites(rule.rhs(), env, &mut sites)?;
    Ok(sites)
}

/// Pushes the use sites in `body` onto `sites`.
fn push_use_sites<'rule>(
    body: &'rule [Predicate],
    env: &'rule PrimitiveEnv,
    sites: &mut UseSites<'rule>,
) -> Result<(), ParseError> {
    for predicate in body {
        match predicate {
            Predicate::PositiveAtom(atom) | Predicate::NegativeAtom(atom) => {
                let columns = declared_columns(atom, &env.decls)?;
                let typed_args = atom.arguments().iter().zip(columns);
                for (arg, column) in typed_args {
                    match arg {
                        AtomArg::Var(var) => {
                            sites.entry(var).or_default().push(UseSite::Column(column));
                        }
                        AtomArg::Pattern(pattern) => push_pattern_use_sites(pattern, sites)?,
                        AtomArg::Const(_) | AtomArg::Placeholder => {}
                    }
                }
            }
            Predicate::Compare(comparison) => {
                for var in comparison.vars_set() {
                    let site = UseSite::Comparison(comparison);
                    sites.entry(var).or_default().push(site);
                }
            }
            Predicate::Aggregate(aggregate) => {
                if let Some(expr) = aggregate.target() {
                    for var in expr.vars_set() {
                        let site = UseSite::Expr { expr, place: None };
                        sites.entry(var).or_default().push(site);
                    }
                }
                push_use_sites(aggregate.body(), env, sites)?;
            }
        }
    }
    Ok(())
}

/// Pushes onto `sites` each variable of `pattern`, a pattern in an atom,
/// as filling a column of its field's type.
fn push_pattern_use_sites<'rule>(
    pattern: &'rule VariantExpr,
    sites: &mut UseSites<'rule>,
) -> Result<(), ParseError> {
    let typed_args = pattern.args().iter().zip(pattern.field_types()?);
    for (arg, field_type) in typed_args {
        if let Some(var) = arg.as_var() {
            let site = UseSite::Column(field_type);
            sites.entry(var).or_default().push(site);
        } else if let Some(inner) = arg.as_variant() {
            push_pattern_use_sites(inner, sites)?;
        }
    }
    Ok(())
}

/// Collects the use sites that `value`, an expression that stands in no
/// typed place, is for its variables.
fn collect_value_use_sites(value: &Arithmetic) -> UseSites<'_> {
    let mut sites = UseSites::new();
    for var in value.vars_set() {
        let site = UseSite::Expr {
            expr: value,
            place: None,
        };
        sites.entry(var).or_default().push(site);
    }
    sites
}

// =============================================================================
// WidthSearch
// =============================================================================

/// Finds the first width that a use asks of `var`, the variable of an
/// aggregate bound to the literal type `kind`.
///
/// A use asks for a type where the rule's check holds `var` to one: the
/// column it fills, the parameter or cast it is an operand of, and, as
/// arithmetic gives all its terms one type, whatever type the expression it
/// is a term of has or has to take. A type of another family is passed over,
/// for that check to report.
struct WidthSearch<'rule> {
    var: &'rule Variable,
    kind: DataType,
    env: &'rule PrimitiveEnv,
    bindings: &'rule Bindings,
}

impl WidthSearch<'_> {
    /// Asks each of `sites`, the use sites of the variable.
    fn ask_sites(&self, sites: &[UseSite]) -> Result<Option<DataType>, ParseError> {
        for site in sites {
            let asked = match *site {
                UseSite::Column(column) => self.ask_var(self.var, Some(column)),
                UseSite::Comparison(comparison) => self.ask_comparison(comparison)?,
                UseSite::Expr { expr, place } => self.ask_expr(expr, place)?,
            };
            if asked.is_some() {
                return Ok(asked);
            }
        }
        Ok(None)
    }

    fn ask_comparison(&self, comparison: &ComparisonExpr) -> Result<Option<DataType>, ParseError> {
        let left = infer_expr(comparison.left(), self.bindings, &self.env.udfs)?;
        let right = infer_expr(comparison.right(), self.bindings, &self.env.udfs)?;
        self.ask_exprs([
            (comparison.left(), right.as_ref()),
            (comparison.right(), left.as_ref()),
        ])
    }

    /// Asks each expression, with the type its place gives it, if any.
    fn ask_exprs<'expr>(
        &self,
        exprs: impl IntoIterator<Item = (&'expr Arithmetic, Option<&'expr DataType>)>,
    ) -> Result<Option<DataType>, ParseError> {
        for (expr, place) in exprs {
            let asked = self.ask_expr(expr, place)?;
            if asked.is_some() {
                return Ok(asked);
            }
        }
        Ok(None)
    }

    /// Asks `expr`, which stands where a value of type `place` belongs.
    fn ask_expr(
        &self,
        expr: &Arithmetic,
        place: Option<&DataType>,
    ) -> Result<Option<DataType>, ParseError> {
        // Only a use is inferred, so that a mistake elsewhere is reported
        // where the rule is checked.
        if !expr.vars().contains(&self.var) {
            return Ok(None);
        }
        let own = infer_expr(expr, self.bindings, &self.env.udfs)?;
        self.ask_terms(expr, agreed(own, place).as_ref())
    }

    /// Asks the terms of `expr`, whose type is `ty` as far as it is known.
    fn ask_terms(
        &self,
        expr: &Arithmetic,
        ty: Option<&DataType>,
    ) -> Result<Option<DataType>, ParseError> {
        for factor in expr.factors() {
            let asked = self.ask_factor(factor, ty)?;
            if asked.is_some() {
                return Ok(asked);
            }
        }
        Ok(None)
    }

    /// [`Self::ask_terms`] for a factor.
    fn ask_factor(
        &self,
        factor: &Factor,
        ty: Option<&DataType>,
    ) -> Result<Option<DataType>, ParseError> {
        match factor {
            Factor::Var(var) => Ok(self.ask_var(var, ty)),
            Factor::Group(expr) => self.ask_terms(expr, ty),
            Factor::Cast(cast) => {
                let own = infer_factor(cast.inner(), self.bindings, &self.env.udfs)?;
                let operand = agreed(own, Some(cast.target()?.root()));
                self.ask_factor(cast.inner(), operand.as_ref())
            }
            Factor::FnCall(call) => {
                let Some((params, _)) = self.env.udfs.get(call.name()) else {
                    // Reported where the call is checked.
                    return Ok(None);
                };
                let params = params.iter().map(|(_, ty)| Some(ty));
                self.ask_exprs(call.args().iter().zip(params))
            }
            Factor::Builtin(call) => {
                // A parameter that accepts several types asks for none.
                let params = call
                    .op()
                    .param_allowed_types()
                    .iter()
                    .map(|allowed| match *allowed {
                        [only] => Some(only),
                        [] | [_, _, ..] => None,
                    });
                self.ask_exprs(call.args().iter().zip(params))
            }
            // A field asks of its argument what a parameter does.
            Factor::Variant(variant) => {
                let fields = variant.field_types()?.iter().map(Some);
                self.ask_exprs(variant.args().iter().zip(fields))
            }
            Factor::Tuple(fields) => {
                let types: &[DataType] = match ty {
                    Some(DataType::FixedTuple(types)) => types,
                    Some(_) | None => &[],
                };
                let typed_fields = fields.iter().enumerate();
                self.ask_exprs(typed_fields.map(|(i, field)| (field, types.get(i))))
            }
            Factor::TupleProj { tuple, .. } => self.ask_expr(tuple, None),
            Factor::VariantRead(read) => self.ask_expr(read.value(), None),
            Factor::Const(_) | Factor::Placeholder | Factor::Aggregate(_) => Ok(None),
        }
    }

    /// Asks `var`, which stands where a value of type `ty` belongs.
    #[must_use]
    fn ask_var(&self, var: &Variable, ty: Option<&DataType>) -> Option<DataType> {
        ty.filter(|ty| var == self.var && self.kind.fits(ty))
            .cloned()
    }
}

/// The type of an expression that infers as `own` where one of type `place`
/// belongs. Where the two disagree it is `own`, and the rule's check reports
/// the place.
#[must_use]
fn agreed(own: Option<DataType>, place: Option<&DataType>) -> Option<DataType> {
    match (own, place) {
        (Some(own), Some(place)) => Some(own.merge(place).unwrap_or(own)),
        (own, None) => own,
        (None, Some(place)) => Some(place.clone()),
    }
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use crate::AggregationOperator;
    use crate::DataType;
    use crate::ParseError;
    use crate::Predicate;
    use crate::assert_err;
    use crate::test_harness::checked;

    /// The type pinned on each aggregate variable of the first rule, in the
    /// order of the variables.
    fn var_types(decls: &str, rule: &str) -> Result<Vec<DataType>, ParseError> {
        let src = format!(
            ".decl Node(x: int16)\n\
             .decl Edge(x: int16, y: int16)\n\
             .decl Name(x: int16, s: symbol)\n\
             .input Node(IO=\"file\", filename=\"Node.csv\", delimiter=\",\")\n\
             .input Edge(IO=\"file\", filename=\"Edge.csv\", delimiter=\",\")\n\
             .input Name(IO=\"file\", filename=\"Name.csv\", delimiter=\",\")\n\
             {decls}\n.output Out\n{rule}\n"
        );
        let program = checked(&src)?;
        let mut types = Vec::new();
        collect_var_types(program.rules()[0].rhs(), &mut types);
        Ok(types)
    }

    /// Pushes the type pinned on each aggregate in `body`, an outer one
    /// before those it holds: the order of their variables.
    fn collect_var_types(body: &[Predicate], out: &mut Vec<DataType>) {
        for predicate in body {
            if let Predicate::Aggregate(aggregate) = predicate {
                let var_type = aggregate.var_type().cloned();
                out.push(var_type.expect("checking types the variable of every aggregate"));
                collect_var_types(aggregate.body(), out);
            }
        }
    }

    /// `count` and `mean` take the width their first use asks for, like
    /// a literal, and default when no use asks; the other operators answer
    /// in their target's type.
    // Cases: declaration of Out, rule, variable type.
    #[rstest]
    #[case(
        ".decl Out(x: int16, c: int64)",
        "Out(x, c) :- Node(x), c = count : Edge(x, _).",
        DataType::Int64
    )]
    #[case(
        ".decl Out(x: int16)",
        "Out(x) :- Node(x), count : Edge(x, _) > 3.",
        DataType::Int32
    )]
    #[case(
        ".decl Out(x: int16)",
        "Out(x) :- Node(x), count : Edge(x, _) > x.",
        DataType::Int16
    )]
    #[case(
        ".decl Out(x: int16, a: float)",
        "Out(x, a) :- Node(x), a = mean y : Edge(x, y).",
        DataType::Float32
    )]
    #[case(
        ".decl Out(x: int16)",
        "Out(x) :- Node(x), mean y : Edge(x, y) > 1.5.",
        DataType::Float64
    )]
    #[case(
        ".decl Out(x: int16, s: int16)",
        "Out(x, s) :- Node(x), s = sum y : Edge(x, y).",
        DataType::Int16
    )]
    #[case(
        ".decl Out(x: int16)",
        "Out(x) :- Node(x), min y : Edge(x, y) > 0.",
        DataType::Int16
    )]
    fn aggregate_variables_take_the_type_their_operator_and_uses_give(
        #[case] decls: &str,
        #[case] rule: &str,
        #[case] expected: DataType,
    ) {
        assert_eq!(var_types(decls, rule).unwrap(), [expected]);
    }

    /// A nested aggregate's variable takes the width its comparisons ask
    /// for, else the enclosing aggregate's type when the target reads it,
    /// else its default.
    // Cases: declaration of Out, rule, outer type, nested type.
    #[rstest]
    #[case(
        ".decl Out(x: int16, s: int64)",
        "Out(x, s) :- Node(x), s = sum count : Edge(y, _) : Edge(x, y).",
        DataType::Int64,
        DataType::Int64
    )]
    #[case(
        ".decl Out(x: int16, c: int64)",
        "Out(x, c) :- Node(x), c = count : { Edge(x, y), count : Edge(y, _) > y }.",
        DataType::Int64,
        DataType::Int16
    )]
    #[case(
        ".decl Out(x: int16, c: int64)",
        "Out(x, c) :- Node(x), c = count : { Edge(x, y), count : Edge(y, _) > 2 }.",
        DataType::Int64,
        DataType::Int32
    )]
    #[case(
        ".decl Out(x: int16, a: float)",
        "Out(x, a) :- Node(x), a = mean count : Edge(y, _) : Edge(x, y).",
        DataType::Float32,
        DataType::Int32
    )]
    fn nested_aggregate_variables_take_the_type_their_uses_give(
        #[case] decls: &str,
        #[case] rule: &str,
        #[case] outer: DataType,
        #[case] nested: DataType,
    ) {
        assert_eq!(var_types(decls, rule).unwrap(), [outer, nested]);
    }

    /// A use inside another aggregate's braces or target asks a width like
    /// any other.
    // Cases: declaration of Out, rule, first type, second type.
    #[rstest]
    #[case(
        ".decl Out(x: int16)",
        "Out(x) :- Node(x), c = count : Edge(x, _), count : { Edge(x, y), y > c } > 0.",
        DataType::Int16,
        DataType::Int32
    )]
    #[case(
        ".decl Out(x: int16, s: int16)",
        "Out(x, s) :- Node(x), c = count : Edge(x, _), s = sum y + c : Edge(x, y).",
        DataType::Int16,
        DataType::Int16
    )]
    fn an_aggregate_variable_used_inside_another_aggregate_takes_that_width(
        #[case] decls: &str,
        #[case] rule: &str,
        #[case] first: DataType,
        #[case] second: DataType,
    ) {
        assert_eq!(var_types(decls, rule).unwrap(), [first, second]);
    }

    /// A cast picks the width of an aggregate variable in its operand, even
    /// inside a call or string constraint, whose own type says nothing of
    /// that width.
    // Cases: declaration of Out, rule, variable types.
    #[rstest]
    #[case::in_a_call(
        ".decl Out(x: int16, s: symbol)",
        "Out(x, to_string(as(c, int64))) :- Node(x), c = count : Edge(x, _).",
        vec![DataType::Int64]
    )]
    #[case::in_a_comparison(
        ".decl Out(x: int16)",
        "Out(x) :- Node(x), c = count : Edge(x, _), as(c, int64) bshl 31 > 0.",
        vec![DataType::Int64]
    )]
    #[case::in_a_string_constraint(
        ".decl Out(x: int16)",
        "Out(x) :- Node(x), c = count : Edge(x, _), \
         contains(\"1\", to_string(as(c, int64))).",
        vec![DataType::Int64]
    )]
    #[case::two_counts_in_one_operand(
        ".decl Out(x: int16, s: symbol)",
        "Out(x, to_string(as((c + d), int64))) :- Node(x), \
         c = count : Edge(x, _), d = count : Edge(_, x).",
        vec![DataType::Int64, DataType::Int64]
    )]
    #[case::nested_in_the_enclosing_target(
        ".decl Out(x: int16, s: int32)",
        "Out(x, s) :- Node(x), \
         s = sum strlen(to_string(as(count : Edge(y, _), int64))) : Edge(x, y).",
        vec![DataType::Int32, DataType::Int64]
    )]
    fn a_cast_picks_the_width_of_an_aggregate_variable_in_its_operand(
        #[case] decls: &str,
        #[case] rule: &str,
        #[case] expected: Vec<DataType>,
    ) {
        assert_eq!(var_types(decls, rule).unwrap(), expected);
    }

    /// A function's parameter picks the width of an aggregate variable passed
    /// to it, wherever the call sits; the call's own type says nothing of
    /// that width.
    // Cases: declaration of Out, rule, variable types.
    #[rstest]
    #[case::in_the_head(
        ".decl Out(x: int16, w: int8)",
        "Out(x, narrow(c)) :- Node(x), c = count : Edge(x, _).",
        vec![DataType::Int64]
    )]
    #[case::in_a_comparison(
        ".decl Out(x: int16)",
        "Out(x) :- Node(x), c = count : Edge(x, _), narrow(c) > 0.",
        vec![DataType::Int64]
    )]
    #[case::in_an_aggregate_target(
        ".decl Out(x: int16, s: int8)",
        "Out(x, s) :- Node(x), c = count : Edge(x, _), s = sum narrow(c) : Edge(x, y).",
        vec![DataType::Int64, DataType::Int8]
    )]
    #[case::nested_in_the_enclosing_target(
        ".decl Out(x: int16, s: int8)",
        "Out(x, s) :- Node(x), s = sum narrow(count : Edge(y, _)) : Edge(x, y).",
        vec![DataType::Int8, DataType::Int64]
    )]
    fn a_parameter_picks_the_width_of_an_aggregate_variable_passed_to_it(
        #[case] decls: &str,
        #[case] rule: &str,
        #[case] expected: Vec<DataType>,
    ) {
        let decls = format!(".extern fn narrow(a: int64) -> int8\n{decls}");
        assert_eq!(var_types(&decls, rule).unwrap(), expected);
    }

    /// A variant's field picks the width of an aggregate variable given to
    /// it, as a parameter does.
    #[test]
    fn a_variant_field_picks_the_width_of_an_aggregate_variable_given_to_it() {
        let decls = ".type Total = Sum { of: int64 }\n.decl Out(x: int16, t: Total)";
        let rule = "Out(x, $Sum(c)) :- Node(x), c = count : Edge(x, _).";
        assert_eq!(var_types(decls, rule).unwrap(), [DataType::Int64]);
    }

    /// A built-in's parameter of one type picks the width of a nested count
    /// passed to it, which would otherwise take its enclosing aggregate's
    /// `int64` and be refused as `substr`'s `int32` index.
    #[test]
    fn a_builtin_parameter_of_one_type_picks_the_width_of_a_nested_count() {
        let types = var_types(
            ".extern fn widen(a: int32) -> int64\n.decl Out(x: int16, s: int64)",
            "Out(x, s) :- Node(x), \
             s = sum widen(strlen(substr(\"abc\", count : Edge(y, _), 1))) : Edge(x, y).",
        );
        assert_eq!(types.unwrap(), [DataType::Int64, DataType::Int32]);
    }

    /// A cast over a call has the call's type, not the type of a variable in
    /// the call's arguments, so that variable takes the width the call's
    /// parameter asks, not the cast's.
    #[test]
    fn a_cast_over_a_call_leaves_an_aggregate_variable_to_the_calls_parameter() {
        let types = var_types(
            ".extern fn widen(a: int16) -> int64\n.decl Out(x: int16, s: symbol)",
            "Out(x, to_string(as(widen(c), int64))) :- Node(x), c = count : Edge(x, _).",
        );
        assert_eq!(types.unwrap(), [DataType::Int16]);
    }

    /// A `count` answer flowing into a column of another family is a head
    /// type error, not a silent conversion.
    #[test]
    fn a_count_into_a_string_column_is_rejected() {
        assert_err!(
            var_types(
                ".decl Out(x: int16, c: symbol)",
                "Out(x, c) :- Node(x), c = count : Edge(x, _).",
            ),
            ParseError::HeadColumnType { .. }
        );
    }

    #[test]
    fn a_sum_over_strings_is_rejected() {
        assert_err!(
            var_types(
                ".decl Out(x: int16)",
                "Out(x) :- Node(x), sum s : Name(x, s) > 0.",
            ),
            ParseError::AggregationInputNotNumeric {
                op: AggregationOperator::Sum,
                ..
            }
        );
    }

    // --- Where a width is asked ---

    /// Every place that holds an aggregate's variable to a type asks it of
    /// the variable, however deep it sits.
    // Cases: declaration of Out, rule, variable types.
    #[rstest]
    #[case::beside_a_term_in_a_call(
        ".decl Out(x: int16)",
        "Out(x) :- Node(x), c = count : Edge(x, _), to_string(c + x) != \"\".",
        vec![DataType::Int16]
    )]
    #[case::beside_a_term_in_a_tuple_field(
        ".decl Out(x: int16)",
        "Out(x) :- Node(x), c = count : Edge(x, _), (c + x, 1) != (x, 1).",
        vec![DataType::Int16]
    )]
    #[case::a_tuple_column_of_the_head(
        ".type Pair = (a: int64, b: int16)\n.decl Out(p: Pair)",
        "Out((c, x)) :- Node(x), c = count : Edge(x, _).",
        vec![DataType::Int64]
    )]
    #[case::a_tuple_it_is_compared_with(
        ".type Pair = (a: int64, b: int16)\n.decl P(p: Pair)\n.decl Out(x: int16)",
        "Out(x) :- P(p), Node(x), c = count : Edge(x, _), p != (c, x).\n\
         P((1, x)) :- Node(x).",
        vec![DataType::Int64]
    )]
    #[case::under_a_cast_over_a_tuple(
        ".type Pair = (a: int64, b: int16)\n.decl Out(p: Pair)",
        "Out(as((c, x), Pair)) :- Node(x), c = count : Edge(x, _).",
        vec![DataType::Int64]
    )]
    #[case::a_negated_column(
        ".decl Wide(v: int64)\nWide(1).\n.decl Out(x: int16)",
        "Out(x) :- Node(x), c = count : Edge(x, _), !Wide(c).",
        vec![DataType::Int64]
    )]
    #[case::a_column_in_the_braces_of_another_aggregate(
        ".decl Out(x: int16)",
        "Out(x) :- Node(x), c = count : Edge(x, _), count : Edge(c, _) > 0.",
        vec![DataType::Int16, DataType::Int32]
    )]
    fn a_use_asks_the_type_its_place_gives(
        #[case] decls: &str,
        #[case] rule: &str,
        #[case] expected: Vec<DataType>,
    ) {
        assert_eq!(var_types(decls, rule).unwrap(), expected);
    }

    /// Two uses that ask for different widths are refused where the rule
    /// disagrees with the first, a column in another aggregate's braces
    /// included.
    // Cases: use.
    #[rstest]
    #[case::a_negated_column("!Node(c)")]
    #[case::a_column_in_braces("count : Edge(c, _) > 0")]
    fn a_use_at_another_width_than_the_first_is_rejected(#[case] other: &str) {
        assert_err!(
            var_types(
                ".decl Out(c: int64)",
                &format!("Out(c) :- c = count : Node(_), {other}."),
            ),
            ParseError::TypeMismatch {
                first_ty: DataType::Int64,
                later_ty: DataType::Int16,
                ..
            }
        );
    }

    // --- Aggregates that share a width ---

    /// A width asked of one aggregate reaches each that has to agree with
    /// it, in whatever order the rule writes them.
    // Cases: rule, variable types.
    #[rstest]
    #[case::the_asked_one_last(
        "Out(d) :- c = count : Node(_), d = count : Edge(_, _), c + d > 0.",
        vec![DataType::Int64, DataType::Int64]
    )]
    #[case::the_asked_one_first(
        "Out(d) :- d = count : Edge(_, _), c = count : Node(_), c + d > 0.",
        vec![DataType::Int64, DataType::Int64]
    )]
    #[case::through_a_third(
        "Out(e) :- c = count : Node(_), d = count : Edge(_, _), e = count : Edge(_, 1), \
         c > d, d > e.",
        vec![DataType::Int64, DataType::Int64, DataType::Int64]
    )]
    #[case::from_an_aggregate_to_what_its_target_reads(
        "Out(s) :- s = sum c + d : { Node(x), d = max e : { Node(y), e = count : Edge(y, _) }, \
         c = count : Edge(x, _) }.",
        vec![DataType::Int64, DataType::Int64, DataType::Int64, DataType::Int64]
    )]
    #[case::from_a_target_to_its_aggregate(
        "Out(1) :- s = max c : { Node(x), c = count : Edge(x, _), as(c, int64) > 0 }, \
         d = count : Node(_), s > d.",
        vec![DataType::Int64, DataType::Int64, DataType::Int64]
    )]
    #[case::between_tuples(
        "Out(d) :- c = count : Node(_), d = count : Edge(_, _), (c, 1) != (d, 2).",
        vec![DataType::Int64, DataType::Int64]
    )]
    fn aggregates_that_have_to_agree_take_one_width(
        #[case] rule: &str,
        #[case] expected: Vec<DataType>,
    ) {
        assert_eq!(var_types(".decl Out(c: int64)", rule).unwrap(), expected);
    }

    /// An aggregate never differs from its target: once it takes a width,
    /// the target does too, before another use can ask it for a second.
    #[test]
    fn a_target_takes_the_width_of_its_aggregate_before_that_of_another_use() {
        assert_err!(
            var_types(
                ".decl Wide(v: int64)\nWide(1).\n.decl Out(s: int32)",
                "Out(s) :- Wide(w), s = max c : { Node(x), c = count : Edge(x, _), c > w }.",
            ),
            ParseError::ComparisonTypeMismatch {
                left: DataType::Int32,
                right: DataType::Int64,
                ..
            }
        );
    }

    /// A target may read an aggregate written after its own, whose type it
    /// then has.
    #[test]
    fn a_tuple_of_a_later_aggregate_is_rejected_as_a_target() {
        assert_err!(
            var_types(
                ".decl Out(a: int16)",
                "Out(a) :- a = min (b, x) : Node(x), b = max y : Node(y).",
            ),
            ParseError::AggregationInputNotNumeric {
                op: AggregationOperator::Min,
                ..
            }
        );
    }

    // --- Defaults ---

    /// Without an ask, a nested aggregate that the target around it reads
    /// takes the type of the enclosing one, if it fits, and the first
    /// written of two that agree takes its own default.
    // Cases: declaration of Out, rule, variable types.
    #[rstest]
    #[case::a_mean_of_means(
        ".decl Out(a: float)",
        "Out(a) :- a = mean m : { Node(x), m = mean y : Edge(x, y) }.",
        vec![DataType::Float32, DataType::Float32]
    )]
    #[case::a_count_in_a_call_in_the_target(
        ".extern fn widen(a: int32) -> int64\n.decl Out(s: int64)",
        "Out(s) :- s = sum widen(strlen(to_string(c))) : { Node(x), c = count : Edge(x, _) }.",
        vec![DataType::Int64, DataType::Int64]
    )]
    #[case::a_mean_before_a_sum_of_literals(
        ".decl Out(x: int16)",
        "Out(1) :- m = mean x : Node(x), s = sum 1.5 : Node(_), m > s.",
        vec![DataType::Float64, DataType::Float64]
    )]
    #[case::a_mean_after_a_sum_of_literals(
        ".decl Out(x: int16)",
        "Out(1) :- s = sum 1.5 : Node(_), m = mean x : Node(x), m > s.",
        vec![DataType::Float32, DataType::Float32]
    )]
    fn an_aggregate_nothing_asks_a_width_of_takes_a_default(
        #[case] decls: &str,
        #[case] rule: &str,
        #[case] expected: Vec<DataType>,
    ) {
        assert_eq!(var_types(decls, rule).unwrap(), expected);
    }
}
