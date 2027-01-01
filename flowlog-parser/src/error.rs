//! Parse errors and grammar-contract internal errors.
//!
//! `ParseError` covers failures reachable from a user-authored `.dl` program
//! across every pipeline stage: syntax errors, duplicate declarations,
//! references to undeclared relations, broken include directives, and the
//! semantic half: type, subtype, and cast errors raised by the checker.
//! Each variant carries a [`Span`] so the renderer can point at the
//! offending source.
//!
//! [`grammar_bug`] produces an [`InternalError`] for Pest grammar contracts
//! that should hold by construction (e.g. an `atom` rule always has an inner
//! `relation_name`). Those aren't user errors, but they still need to surface
//! as a structured diagnostic rather than a SIGABRT.

use std::fmt;
use std::io;
use std::path::PathBuf;

use codespan_reporting::diagnostic::Diagnostic as CsDiagnostic;
use codespan_reporting::diagnostic::Label;
use flowlog_common::BUG_URL;
use flowlog_common::Diagnostic;
use flowlog_common::FileId;
use flowlog_common::InternalError;
use flowlog_common::MAX_INSTANTIATION_DEPTH;
use flowlog_common::MAX_ROW_WIDTH;
use flowlog_common::Span;
use flowlog_common::labels;
use flowlog_common::primary_label;
use flowlog_common::secondary_label;
use thiserror::Error;

use crate::AggregationOperator;
use crate::ArithmeticOperator;
use crate::BuiltinOperator;
use crate::ComparisonOperator;
use crate::DataType;
use crate::Mutability;
use crate::Rule;
use crate::Semilattice;
use crate::Variable;

/// Which `.decl`-style directive is being reported.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DirectiveKind {
    Input,
    Output,
    PrintSize,
}

impl fmt::Display for DirectiveKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            DirectiveKind::Input => ".input",
            DirectiveKind::Output => ".output",
            DirectiveKind::PrintSize => ".printsize",
        })
    }
}

/// Where in a rule's body an unsafe variable stands. Only affects the
/// rendered wording; every kind shares the same range-restriction rule.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UnsafePredicateKind {
    Negation,
    Comparison,
    /// A computed argument of a pattern in a positive atom: `x + 1` in
    /// `R($B(x + 1))`.
    PatternArgument,
}

impl fmt::Display for UnsafePredicateKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Negation => "negated atom",
            Self::Comparison => "comparison",
            Self::PatternArgument => "pattern argument",
        })
    }
}

/// Returns the types a built-in parameter accepts, as diagnostics spell them:
/// `scalars` joined by `|`, then `tuple` when the parameter takes any tuple.
fn builtin_param_types(op: BuiltinOperator, index: usize, scalars: &[DataType]) -> String {
    let mut types: Vec<String> = scalars.iter().map(DataType::to_string).collect();
    if op.param_accepts_tuple(index) {
        types.push("tuple".to_owned());
    }
    types.join(" | ")
}

/// Build the `[primary, secondary]` label pair for a diagnostic that
/// points at two sites, such as "duplicate X, first declared at Y". Dummy
/// spans (no source position) drop out instead of pointing at a bogus
/// file.
fn dup_labels(span: Span, prior: Span, here: &str, first: &str) -> Vec<Label<FileId>> {
    [
        primary_label(span).map(|l| l.with_message(here)),
        secondary_label(prior).map(|l| l.with_message(first)),
    ]
    .into_iter()
    .flatten()
    .collect()
}

/// Single-element label vec for diagnostics that only point at one span.
/// Returns an empty vec for dummy spans rather than fabricating a location.
fn primary_only(span: Span) -> Vec<Label<FileId>> {
    primary_label(span).into_iter().collect()
}

/// Errors raised while parsing a FlowLog program.
#[non_exhaustive]
#[derive(Debug, Error)]
pub enum ParseError {
    /// The input violates the grammar or its enclosing syntax context.
    #[error("syntax error: {message}")]
    Syntax { span: Span, message: String },

    /// Two `.decl` declarations share a name (or case-colliding raw names).
    #[error("duplicate declaration of relation `{name}`")]
    DuplicateDecl {
        span: Span,
        prior: Span,
        name: String,
    },

    /// Two `.extern` declarations share a name, an `.extern fn` or an
    /// `.extern semilattice` each: both name a function of the one Rust
    /// module.
    #[error("duplicate declaration of extern function `{name}`")]
    DuplicateExternFn {
        span: Span,
        prior: Span,
        name: String,
    },

    /// An `.extern fn` has the name of a built-in function.
    #[error("`{name}` is a built-in function and cannot name an extern function")]
    ReservedExternFnName { span: Span, name: String },

    /// `.extern fn f(x: T) -> U` where `T` or `U` is undeclared.
    #[error("extern function `{function}` references unknown type `{name}`")]
    UnknownExternFnType {
        span: Span,
        function: String,
        name: String,
    },

    /// Two attributes in one `.decl` share a name (or case-colliding raw names).
    #[error("duplicate attribute `{name}` in relation `{relation}`")]
    DuplicateAttribute {
        span: Span,
        prior: Span,
        relation: String,
        name: String,
    },

    /// Two directives of the same kind target the same relation.
    #[error("duplicate {kind} directive for relation `{name}`")]
    DuplicateDirective {
        span: Span,
        prior: Span,
        kind: DirectiveKind,
        name: String,
    },

    /// A directive names a relation that was never `.decl`-d.
    #[error("{kind} directive references undeclared relation `{name}`")]
    UndeclaredInDirective {
        span: Span,
        kind: DirectiveKind,
        name: String,
    },

    /// A rule head or body atom names a relation that was never `.decl`-d.
    #[error("rule references undeclared relation `{name}`")]
    UndeclaredInRule { span: Span, name: String },

    /// A ground fact names a relation that was never `.decl`-d.
    #[error("fact references undeclared relation `{name}`")]
    UndeclaredInFact { span: Span, name: String },

    /// A built-in call passes the wrong number of arguments. Carries the
    /// keyword as the user spelled it.
    #[error("built-in `{op}` expects {expected} argument(s) but got {found}")]
    BuiltinArity {
        span: Span,
        op: &'static str,
        expected: usize,
        found: usize,
    },

    /// An `.include` directive's target could not be opened.
    #[error("failed to read included file `{}`: {source}", path.display())]
    IncludeIo {
        span: Span,
        path: PathBuf,
        #[source]
        source: io::Error,
    },

    /// An `.include` chain cycles back to a file already being loaded.
    #[error("circular include of `{}`", path.display())]
    CircularInclude {
        span: Span,
        path: PathBuf,
        /// Files currently being loaded, outer-most first.
        chain: Vec<PathBuf>,
    },

    /// Two `.type` declarations share a name.
    #[error("duplicate `.type` declaration of `{name}`")]
    DuplicateTypeDecl {
        span: Span,
        prior: Span,
        name: String,
    },

    /// `.type X = Y` (or `<:`) where `Y` is undeclared.
    #[error("`.type {name} = ...` references unknown type `{parent}`")]
    UnknownTypeParent {
        span: Span,
        name: String,
        parent: String,
    },

    /// `.type` declarations that refer to one another in a cycle, as
    /// `.type A <: B` with `.type B = A`, or one that refers to itself.
    /// `others` holds where the rest of the cycle is declared and the name
    /// each declares, in the order each refers to the next. Algebraic data
    /// types that hold one another, directly or through an alias, are no
    /// cycle by themselves: where a cycle passes through them, only the
    /// one that refers to a declaration outside them is named. The name
    /// tells apart the types of two instances of one component, which
    /// share a span.
    #[error("circular `.type` declaration involving `{name}`")]
    CircularTypeDecl {
        span: Span,
        name: String,
        others: Vec<(Span, String)>,
    },

    /// `.decl R(x: T)` where `T` is undeclared.
    #[error("attribute references unknown type `{name}`")]
    UnknownAttributeType { span: Span, name: String },

    /// `.type T = ( f: U, ... )` where field type `U` is undeclared.
    #[error("tuple type `{tuple}` field `{field}` references unknown type `{field_type}`")]
    TupleFieldUnknownType {
        span: Span,
        tuple: String,
        field: String,
        field_type: String,
    },

    /// `.type T = ( ..., f: T, ... )`: a tuple that references its own type.
    /// Recursive tuples (cons-lists / trees) are not supported.
    #[error("tuple type `{name}` is recursive; recursive tuples are not supported")]
    RecursiveTuple { span: Span, name: String },

    /// `.type X <: Y` where `Y` is a tuple type. Tuples are not subtypeable.
    #[error("`.type {name} <: {parent}`: tuples cannot be subtyped")]
    SubtypeOfTuple {
        span: Span,
        name: String,
        parent: String,
    },

    /// `.type X <: Y` where `Y` is a union type. Unions are not
    /// subtypeable.
    #[error("`.type {name} <: {parent}`: unions cannot be subtyped")]
    SubtypeOfUnion {
        span: Span,
        name: String,
        parent: String,
    },

    /// `.type T <: ( ... )`: an inline tuple RHS declared with `<:`. A tuple
    /// definition is its own kind of `.type` and must use `=`.
    #[error("`.type {name} <: ( ... )`: a tuple type must be defined with `=`, not `<:`")]
    TupleSubtypeDecl { span: Span, name: String },

    /// `.type T <: A | B`: a union RHS declared with `<:`. A union
    /// definition is its own kind of `.type` and must use `=`.
    #[error("`.type {name} <: ... | ...`: a union type must be defined with `=`, not `<:`")]
    UnionSubtypeDecl { span: Span, name: String },

    /// `.type T = A | B` where member `B` is a tuple type.
    #[error("union type `{name}` has the tuple type `{member}` as a member")]
    UnionOfTuple {
        span: Span,
        name: String,
        member: String,
    },

    /// `.type T <: A {} | B {}`: an algebraic data type declared with
    /// `<:`. Its definition is its own kind of `.type` and must use `=`.
    #[error(
        "`.type {name} <: ... {{}}`: an algebraic data type must be defined with `=`, not `<:`"
    )]
    AdtSubtypeDecl { span: Span, name: String },

    /// `.type T = A { x: U }` where field type `U` is undeclared.
    #[error("variant `{variant}` field `{field}` references unknown type `{field_type}`")]
    AdtFieldUnknownType {
        span: Span,
        variant: String,
        field: String,
        field_type: String,
    },

    /// `.type T = A { x: (a: number) }`: a variant's field that is a
    /// tuple, written in place or by the name of a tuple type.
    #[error("variant `{variant}` field `{field}` is a tuple, which a variant cannot hold yet")]
    AdtFieldTuple {
        span: Span,
        variant: String,
        field: String,
    },

    /// `$B(1, 2)` where the variant `B` declares another number of fields.
    #[error("variant `{variant}` has {expected} field(s) but got {found}")]
    VariantArity {
        span: Span,
        variant: String,
        expected: usize,
        found: usize,
    },

    /// `v = $B(x)` or `R($B(x))` where the value matched against the
    /// variant `B` is not of the type that declares it.
    #[error("pattern `${variant}` matches a `{expected}` but got `{found}`")]
    VariantPatternType {
        span: Span,
        variant: String,
        expected: DataType,
        found: DataType,
    },

    /// `$B(x)` where `x` is not of the type the variant `B` declares for
    /// the field at `index`, counted from 0.
    #[error("variant `{variant}` field {index} expects `{expected}` but got `{found}`")]
    VariantFieldType {
        span: Span,
        variant: String,
        index: usize,
        expected: DataType,
        found: DataType,
    },

    /// An instantiated component declares an algebraic data type. A
    /// component no `.init` names is never expanded, so nothing in its
    /// body is checked, this included.
    #[error("algebraic data type `{name}` is declared in a component, which is not supported yet")]
    AdtInComponent { span: Span, name: String },

    /// Two variants share a name, in one algebraic data type or in two.
    #[error("duplicate variant `{variant}`")]
    DuplicateVariant {
        span: Span,
        prior: Span,
        variant: String,
    },

    /// An algebraic data type or a variant has a name the language
    /// reserves.
    #[error("`{name}` is reserved and cannot name an algebraic data type or a variant")]
    ReservedAdtName { span: Span, name: String },

    /// `.type T <: A` where `A` is an algebraic data type.
    #[error("cannot subtype the algebraic data type `{parent}` in `.type {name} <: {parent}`")]
    SubtypeOfAdt {
        span: Span,
        name: String,
        parent: String,
    },

    /// `.type T = A | B` where member `B` is an algebraic data type.
    #[error("union type `{name}` has the algebraic data type `{member}` as a member")]
    UnionOfAdt {
        span: Span,
        name: String,
        member: String,
    },

    /// `$B()` where no algebraic data type declares a variant `B`.
    #[error("unknown variant `{variant}`")]
    UnknownVariant { span: Span, variant: String },

    /// `.type T = A | B` where `B` lowers to another primitive than `A`,
    /// whose primitive is `root`.
    #[error(
        "union type `{name}` mixes primitives: member `{member}` is a `{member_root}`, not a `{root}`"
    )]
    UnionRootMismatch {
        span: Span,
        name: String,
        root: String,
        member: String,
        member_root: String,
    },

    /// `.decl R(...)` with more columns than a row holds.
    #[error(
        "relation `{name}` declares {width} columns, more than the {MAX_ROW_WIDTH} a row holds"
    )]
    RelationTooWide {
        span: Span,
        name: String,
        width: usize,
    },

    /// `.type T = ( ... )` with more fields than a row holds.
    #[error("tuple type `{name}` has {width} fields, more than the {MAX_ROW_WIDTH} a row holds")]
    TupleTooWide {
        span: Span,
        name: String,
        width: usize,
    },

    /// A tuple expression `( ... )` with more fields than a row holds.
    #[error("tuple has {width} fields, more than the {MAX_ROW_WIDTH} a row holds")]
    TupleLiteralTooWide { span: Span, width: usize },

    /// `.input R` where `R` has a tuple-typed column. Tuples are constructed
    /// by rules, never read from EDB facts.
    #[error("`.input {name}` is not allowed: relation `{name}` has a tuple-typed column")]
    TupleInInput { span: Span, name: String },

    /// `.input R(IO="...")` naming storage no reader implements. The set is
    /// closed, so a misspelling would otherwise leave the relation with no
    /// startup facts and no complaint.
    #[error("unknown `.input` IO `{io}`")]
    UnknownInputIo { span: Span, io: String },

    /// `.input`/`.output R(delimiter="...")` that names no single byte to
    /// split cells on, or names one the line reader has already consumed.
    #[error("delimiter must be one ASCII character, not \"{}\"", .value.escape_debug())]
    InvalidDelimiter { span: Span, value: String },

    /// `.output R(IO="...")` naming a sink FlowLog does not write.
    #[error("unknown `.output` IO `{io}`")]
    UnknownOutputIo { span: Span, io: String },

    /// `.output R(order_by="...")` that names no column of `relation`, or
    /// spells a clause the sink cannot read.
    #[error("invalid `order_by` for relation `{relation}`: {reason}")]
    InvalidOrderBy {
        span: Span,
        relation: String,
        reason: String,
    },

    /// `.output R(limit="...")` whose value is not a row count.
    #[error("invalid `limit` `{value}` for relation `{relation}`")]
    InvalidLimit {
        span: Span,
        relation: String,
        value: String,
    },

    /// `.output R(limit=...)` with no `order_by`, which leaves which rows
    /// survive up to the order they were derived in.
    #[error("`limit` on relation `{relation}` needs an `order_by`")]
    LimitWithoutOrderBy { span: Span, relation: String },

    /// `.init c = Foo<...>` where `Foo` was never declared as a `.comp`.
    #[error("unknown component `{name}`")]
    UnknownComponent { span: Span, name: String },

    /// `.comp A : B { ... }` where the inheritance chain cycles back to `A`.
    #[error("circular component inheritance involving `{name}`")]
    CircularInheritance { span: Span, name: String },

    /// An `.init` in an instance of the component it names, directly or
    /// through others, with the same type arguments: expanding it would
    /// never end. `root` is the top-level `.init` the expansion started
    /// from.
    #[error("circular component instantiation involving `{name}`")]
    CircularInstantiation {
        span: Span,
        root: Span,
        name: String,
    },

    /// An `.init` nested more than [`MAX_INSTANTIATION_DEPTH`] instances
    /// deep. `root` is the top-level `.init` the expansion started from.
    #[error("component instances are nested more than {MAX_INSTANTIATION_DEPTH} deep")]
    InstantiationTooDeep {
        span: Span,
        root: Span,
        name: String,
    },

    /// `.init c = Foo<...>` passes a different number of type arguments
    /// than `Foo`'s `.comp` declaration accepts.
    #[error("component `{name}` expects {expected} type argument(s) but got {found}")]
    ComponentArityMismatch {
        span: Span,
        name: String,
        expected: usize,
        found: usize,
    },

    /// A dotted reference like `cfg.X` appears in a component body but
    /// `cfg` is neither a nested init nor a bound type-parameter.
    #[error("unresolved qualified reference `{path}`")]
    UnresolvedQualifiedRef { span: Span, path: String },

    /// `overridable` keyword on a top-level `.decl`. The keyword only
    /// makes sense inside a `.comp` body where a subcomponent might
    /// supply an `.override`.
    #[error("`overridable` is only allowed on a `.decl` inside a `.comp` body")]
    OverridableOutsideComp { span: Span, name: String },

    /// `.override Foo` in a subcomponent, but no `.decl Foo` was
    /// inherited from any parent component.
    #[error("override of undeclared relation `{name}`")]
    OverrideUnknownRelation { span: Span, name: String },

    /// `.override Foo` in a subcomponent, but the inherited `.decl Foo`
    /// is not marked `overridable`.
    #[error("override of non-overridable relation `{name}`")]
    OverrideOfNonOverridable {
        span: Span,
        prior: Span,
        name: String,
    },

    /// Subcomponent has `.override Foo` and also redeclares `.decl Foo`.
    /// Override only applies to *inherited* relations, so a local
    /// redeclaration would shadow the inherited decl and leave nothing
    /// for `.override` to target.
    #[error("override of non-inherited relation `{name}`")]
    OverrideRedeclaresRelation {
        span: Span,
        prior: Span,
        name: String,
    },

    /// `.plan` index count does not match the rule's positive-atom count.
    #[error("`.plan` expects {expected} index(es) (one per positive body atom) but got {found}")]
    PlanArityMismatch {
        span: Span,
        expected: usize,
        found: usize,
    },

    /// `.plan` references an index outside `1..=positive_atom_count`.
    #[error("`.plan` index {index} is out of range (valid: 1..={max})")]
    PlanIndexOutOfRange {
        span: Span,
        index: usize,
        max: usize,
    },

    /// `.plan` lists the same index twice; must be a permutation.
    #[error("`.plan` lists positive-atom index {index} more than once")]
    PlanDuplicateIndex { span: Span, index: usize },

    /// A fact holds what is no value, a constant or a variant of values.
    /// A written fact holds a variable, an aggregate, or an expression
    /// with an operator or a call (`R(1 + 2).`), which is not folded
    /// there. Or assignment substitution emptied a rule's body and its
    /// head did not fold to values: an unbound head variable, a division
    /// by zero, a call. The planner requires at least one positive atom,
    /// so such a rule is rejected during constant folding rather than
    /// panicking downstream.
    #[error("a fact must hold only constants and variants of them")]
    GroundRuleNotConst { span: Span },

    /// A `_` placeholder alone in parentheses. `(_)` is neither grouping
    /// (a placeholder is not an expression) nor a tuple (no comma).
    #[error("`_` cannot be grouped: `(_)` is neither a tuple nor an expression")]
    GroupedPlaceholder { span: Span },

    /// A string token is not a valid Rust string literal. FlowLog strings
    /// follow Rust syntax (quoted with Rust's escape alphabet, or raw);
    /// unknown escapes are errors, unlike Souffle's pass-through.
    #[error("invalid string literal: {reason}")]
    InvalidStringLiteral { span: Span, reason: String },

    // --- Semantic (type-check) errors ---
    /// A variable is bound to one type and later reused with another.
    #[error("variable `{var}` bound as `{first_ty}` but used as `{later_ty}`")]
    TypeMismatch {
        var: Variable,
        first_ty: DataType,
        first_span: Span,
        later_ty: DataType,
        later_span: Span,
    },

    /// Two factors of a single arithmetic expression have different types.
    #[error("mixed types in arithmetic expression: `{left}` and `{right}`")]
    ArithmeticTypeMismatch {
        span: Span,
        left: DataType,
        right: DataType,
    },

    /// An arithmetic operator applied to an incompatible type.
    #[error("arithmetic operator `{op}` is not allowed on `{ty}`")]
    ArithmeticOpNotAllowed {
        span: Span,
        op: ArithmeticOperator,
        ty: DataType,
    },

    /// The two sides of a comparison have different types.
    #[error("comparison sides disagree: `{left}` {op} `{right}`")]
    ComparisonTypeMismatch {
        span: Span,
        op: ComparisonOperator,
        left: DataType,
        right: DataType,
    },

    /// An ordering comparison (`<`, `<=`, `>`, `>=`) applied to a type
    /// with no natural order (`Bool`).
    #[error("comparison operator `{op}` is not allowed on `{ty}`")]
    ComparisonOpNotAllowed {
        span: Span,
        op: ComparisonOperator,
        ty: DataType,
    },

    /// A constant in an atom or head position doesn't fit the declared
    /// column family (`5.0` into `Int32`, `"x"` into `Bool`, ...), or a
    /// variant written in a fact is of another type than its column.
    #[error("literal `{literal}` does not fit column type `{expected}`")]
    LiteralColumnMismatch {
        span: Span,
        literal: String,
        expected: DataType,
    },

    /// A numeric literal's value does not fit the width its context pins
    /// it to (`300` into an `int8` column).
    #[error("literal `{literal}` is out of range for `{target}`")]
    LiteralOutOfRange {
        span: Span,
        literal: String,
        target: DataType,
    },

    /// A UDF call has no matching `.extern fn` declaration.
    #[error("call to undeclared UDF `{name}`")]
    UndeclaredUdf { span: Span, name: String },

    /// A UDF call passes the wrong number of arguments.
    #[error("UDF `{name}` expects {expected} argument(s) but got {found}")]
    UdfArity {
        span: Span,
        name: String,
        expected: usize,
        found: usize,
    },

    /// A UDF argument's type doesn't match the declared parameter.
    #[error("UDF `{name}` parameter `{param}` expects `{expected}` but got `{found}`")]
    UdfArgType {
        span: Span,
        name: String,
        param: String,
        expected: DataType,
        found: DataType,
    },

    /// A built-in argument's type is not one its parameter accepts. Arity is
    /// enforced earlier by [`ParseError::BuiltinArity`], so this reports only
    /// a per-argument type mismatch. `expected` is the set of accepted scalar
    /// types (one for a fixed parameter, several for a polymorphic one like
    /// `to_string`); a parameter that also takes any tuple says so through
    /// [`BuiltinOperator::param_accepts_tuple`].
    #[error(
        "built-in `{op}` argument {arg_index} expects `{}` but got `{found}`",
        builtin_param_types(*.op, *.arg_index, .expected)
    )]
    BuiltinArgType {
        span: Span,
        op: BuiltinOperator,
        arg_index: usize,
        expected: Vec<DataType>,
        found: DataType,
    },

    /// `ord(s)` was used without `--str-intern`. `ord` returns the
    /// symbol's intern key, which only exists when strings are
    /// interned; there's no collision-free fallback to use otherwise.
    #[error("built-in `ord` requires `--str-intern` to be enabled")]
    OrdRequiresStrIntern { span: Span },

    /// `ord`'s operand holds a numeric literal that nothing gives a width.
    /// A tuple's type includes each field's width, and `ord` numbers a
    /// tuple among those of its type, so a default width could number the
    /// tuple apart from the same tuple in a column of another width.
    #[error("built-in `ord` cannot number a literal of unknown width")]
    OrdLiteralWidth { span: Span },

    /// A tuple destructure (`(a, b) = x`) doesn't match `x`'s type: `x` is
    /// not a tuple, or the pattern has more fields than the tuple.
    #[error("invalid tuple destructure: {detail}")]
    TupleDestructure { span: Span, detail: String },

    /// A tuple construct (`(e0, ...)`) doesn't match the declared tuple type;
    /// wrong field count or a field whose value type doesn't fit.
    #[error("invalid tuple construct: {detail}")]
    TupleConstruct { span: Span, detail: String },

    /// `sum` / `mean` / `min` / `max` applied to a non-numeric input.
    #[error("aggregation `{op}` requires a numeric input but got `{ty}`")]
    AggregationInputNotNumeric {
        span: Span,
        op: AggregationOperator,
        ty: DataType,
    },

    /// A head column's type disagrees with the relation's `.decl`.
    #[error("head column {col} of `{rel}` expects `{expected}` but produces `{found}`")]
    HeadColumnType {
        span: Span,
        rel: String,
        col: usize,
        expected: DataType,
        found: DataType,
    },

    /// A head's arity disagrees with the relation's `.decl`.
    #[error("head `{rel}` expects arity {expected} but got {found}")]
    HeadArity {
        span: Span,
        rel: String,
        expected: usize,
        found: usize,
    },

    /// A body atom's arity disagrees with the relation's `.decl`.
    #[error("atom `{rel}` expects arity {expected} but got {found}")]
    AtomArity {
        span: Span,
        rel: String,
        expected: usize,
        found: usize,
    },

    /// A variable bound as `first_ty` at `first_span` is used as `later_ty` at
    /// `later_span`, but the types have no value in common: sibling subtypes
    /// or unions that share no type.
    #[error(
        "variable `{var}` is bound as `{first_ty}` but used as `{later_ty}` (no common subtype)"
    )]
    SubtypeMismatch {
        var: Variable,
        first_ty: String,
        first_span: Span,
        later_ty: String,
        later_span: Span,
    },

    /// Comparison operands with no common subtype; e.g. `x = y` where
    /// `x: UserId` and `y: ProductId` are siblings of `number`.
    #[error("comparison operands have incompatible subtypes: `{left_ty}` and `{right_ty}`")]
    ComparisonSubtypeMismatch {
        span: Span,
        left_ty: String,
        right_ty: String,
    },

    /// Narrowing in a head column without an explicit `as()`.
    #[error(
        "head column {col} of `{rel}` expects `{expected}` but receives `{found}` (use `as(expr, {expected})` to narrow)"
    )]
    HeadSubtypeMismatch {
        span: Span,
        rel: String,
        col: usize,
        expected: String,
        found: String,
    },

    /// `$B(x)` where `x` is of a type that does not widen into the one the
    /// variant `B` declares for the field at `index`, counted from 0: a
    /// sibling subtype, or the parent of the field's.
    #[error(
        "variant `{variant}` field {index} expects `{expected}` but receives `{found}` (use `as(expr, {expected})` to narrow)"
    )]
    VariantFieldSubtype {
        span: Span,
        variant: String,
        index: usize,
        expected: String,
        found: String,
    },

    /// `f(x)` where `x` is of a type that does not widen into the one the
    /// UDF `f` declares for its parameter `param`: a sibling subtype, the
    /// parent of the parameter's, or another tuple of the same fields. For
    /// a tuple written out, `span` and the two types are those of the
    /// first field that does not widen.
    #[error(
        "UDF `{name}` parameter `{param}` expects `{expected}` but receives `{found}` (use `as(expr, {expected})` to narrow)"
    )]
    UdfArgSubtype {
        span: Span,
        name: String,
        param: String,
        expected: String,
        found: String,
    },

    /// `as(expr, T)` where source and target have different primitive roots.
    #[error("illegal cast: cannot cast `{from}` to `{to}` (different primitive roots)")]
    IllegalCast {
        span: Span,
        from: String,
        to: String,
    },

    /// `as(expr, T)` where `T` is undeclared.
    #[error("unknown cast target type `{name}`")]
    UnknownCastType { span: Span, name: String },

    /// A rule head references a variable never bound by a positive body
    /// atom. Valid syntax, but the variable has no value at evaluation time.
    #[error("unknown head variable `{var}`")]
    UnknownHeadVariable {
        head_span: Span,
        rule_span: Span,
        var: Variable,
    },

    /// A variable in a negated atom, in a comparison (UDF filters included)
    /// or in a computed argument of a pattern is bound by no positive body
    /// atom and no aggregate, nor assigned a value over variables they
    /// bind, breaking the range-restriction rule of Datalog with negation.
    #[error("unsafe variable `{var}` in {kind} `{predicate}`")]
    UnsafeVariable {
        kind: UnsafePredicateKind,
        /// Display form of the offending predicate.
        predicate: String,
        predicate_span: Span,
        rule_span: Span,
        var: Variable,
    },

    /// A variant in a negated atom holds a `_` or a variable that nothing
    /// binds: `!R($B(_))`. A negated atom binds nothing, so the variant is
    /// a value to look up, all of it known.
    #[error("variant `{variant}` in a negated atom holds `{var}`, which nothing binds")]
    UnboundNegatedVariant {
        /// Display form of the variant.
        variant: String,
        variant_span: Span,
        rule_span: Span,
        var: Variable,
    },

    /// A variable an aggregate's target or comparison reads is bound
    /// nowhere: the aggregate's own body does not bind it, and the rule
    /// outside the aggregate does not mention it.
    #[error("variable `{var}` in an aggregate is never bound")]
    UnboundAggregateVariable {
        span: Span,
        rule_span: Span,
        var: Variable,
    },

    /// A variable an aggregate shares with the rest of its rule is not
    /// bound by a body around the aggregate: the rule's or an enclosing
    /// aggregate's. A shared variable selects which group the aggregate
    /// counts, so its value must be fixed first.
    #[error("variable `{var}` is shared with an aggregate but not bound outside it")]
    UngroundedAggregateVariable {
        span: Span,
        rule_span: Span,
        var: Variable,
    },

    /// Every variable of an aggregate's target is bound outside the
    /// aggregate, so the target has one value per group and the aggregate
    /// nothing to range over. Souffle instead reads such a target variable
    /// as a fresh one, local to the aggregate; FlowLog reads the variable
    /// the rule, or an aggregate around this one, binds.
    #[error("aggregate target `{target}` is fixed outside the aggregate")]
    FixedAggregateTarget {
        span: Span,
        rule_span: Span,
        target: String,
    },

    /// An aggregate's braces read nothing: no relation, nested aggregates
    /// included, and no variable of the rule. There is no row to match,
    /// so nothing to aggregate over. Souffle answers such braces, a
    /// constant condition, as one match when the condition holds.
    #[error("aggregate braces read no relation and no variable of the rule")]
    EmptyAggregateBraces { span: Span, rule_span: Span },

    /// An aggregate needs its own value before it can be computed: it reads
    /// itself, or each of `through` in turn and the last reads it.
    #[error("aggregate depends on its own value")]
    AggregateCycle { span: Span, through: Vec<Span> },

    /// A relation declares more than one semilattice column. A semilattice
    /// merges one value per combination of the other columns.
    #[error("relation `{relation}` declares more than one semilattice column")]
    MultipleSemilatticeColumns { span: Span, relation: String },

    /// A semilattice column's type has no order to take the least or greatest
    /// value in: it must be numeric, a string, or a tuple of such types.
    #[error("semilattice column `{column}` of `{relation}` has the unordered type `{ty}`")]
    SemilatticeColumnType {
        span: Span,
        relation: String,
        column: String,
        semilattice: Semilattice,
        ty: DataType,
    },

    /// A `.decl` lists more than one choice domain (`choice-domain x, y`).
    /// A relation takes one domain; several are not supported yet.
    #[error("relation `{relation}` declares more than one choice domain")]
    MultipleChoiceDomains { span: Span, relation: String },

    /// A choice domain names a column its relation does not declare.
    #[error("the choice domain of `{relation}` names no column `{column}`")]
    UnknownChoiceColumn {
        span: Span,
        relation: String,
        column: String,
    },

    /// A choice domain names one column twice.
    #[error("the choice domain of `{relation}` names column `{column}` twice")]
    DuplicateChoiceColumn {
        span: Span,
        prior: Span,
        relation: String,
        column: String,
    },

    /// `.extern semilattice f<T>` where `T` is undeclared.
    #[error("semilattice `{semilattice}` references unknown type `{name}`")]
    UnknownSemilatticeType {
        span: Span,
        semilattice: String,
        name: String,
    },

    /// A semilattice column names a merge that is neither `min` nor `max`, and
    /// no `.extern semilattice` declares it.
    #[error("column `{column}` of `{relation}` names the undeclared semilattice `{name}`")]
    UndeclaredSemilattice {
        span: Span,
        relation: String,
        column: String,
        name: String,
    },

    /// A semilattice column's type is not the one its semilattice is declared
    /// to merge.
    #[error(
        "column `{column}` of `{relation}` has the type `{ty}`, \
         but its semilattice merges `{merged}`"
    )]
    SemilatticeTypeMismatch {
        span: Span,
        /// Where the semilattice is declared.
        declared: Span,
        relation: String,
        column: String,
        /// The column's type, as its declaration names it.
        ty: String,
        /// The type the semilattice merges, as its declaration names it.
        merged: String,
    },

    /// A relation declares both a semilattice column and a choice domain, two
    /// merges of its rows with no order between them.
    #[error("relation `{relation}` declares both a semilattice column and a choice domain")]
    SemilatticeWithChoiceDomain { span: Span, relation: String },

    /// A `.decl` names a mutability, but no `.input` or inline fact feeds
    /// the relation: only rules derive it, so its mutability is inferred.
    #[error("mutability `{mutability}` on derived relation `{name}`")]
    MutabilityOnDerivedRelation {
        span: Span,
        name: String,
        mutability: Mutability,
    },

    /// Two SQLite outputs to one database whose names differ by a leading
    /// underscore: the dictionary layout stores `name` in a table named
    /// `shadow`, the view the other relation would present.
    #[error(
        "SQLite outputs `{name}` and `{shadow}` to `{filename}` collide: the dictionary layout \
         stores `{name}` in a table named `{shadow}`"
    )]
    SqliteOutputCollision {
        span: Span,
        prior: Span,
        name: String,
        shadow: String,
        filename: String,
    },

    /// A SQLite output named `_SymbolTable`: the dictionary layout would
    /// store it in a table named `__SymbolTable`, the symbol table itself.
    #[error(
        "SQLite output `{name}` to `{filename}` collides with the symbol table: the dictionary \
         layout stores it in a table named `__SymbolTable`"
    )]
    SqliteOutputReserved {
        span: Span,
        name: String,
        filename: String,
    },

    /// The program names no `.output` and no `.printsize`, so nothing it
    /// derives could be observed.
    #[error("program has no `.output` or `.printsize` directive")]
    NoOutput,

    /// A grammar contract the Pest grammar should have made unreachable. Not a
    /// user error; reported as an internal compiler bug.
    #[error(transparent)]
    Internal(#[from] InternalError),
}

impl ParseError {
    /// Construct a [`ParseError::Syntax`] from a Pest error, anchoring the
    /// span to `file`.
    pub(crate) fn syntax_from_pest(err: &pest::error::Error<Rule>, file: FileId) -> Self {
        use pest::error::InputLocation;
        let (start, end) = match err.location {
            InputLocation::Pos(p) => (p as u32, p as u32),
            InputLocation::Span((s, e)) => (s as u32, e as u32),
        };
        ParseError::Syntax {
            span: Span::new(file, start, end),
            message: err.variant.message().into_owned(),
        }
    }
}

impl Diagnostic for ParseError {
    fn to_diagnostic(&self) -> CsDiagnostic<FileId> {
        let base = CsDiagnostic::error().with_message(self.to_string());
        match self {
            // An internal error renders as its own bug-report diagnostic; every
            // other variant is a user diagnostic built on `base`.
            ParseError::Internal(e) => e.to_diagnostic(),

            ParseError::DuplicateDecl { span, prior, .. }
            | ParseError::DuplicateExternFn { span, prior, .. } => {
                base.with_labels(dup_labels(*span, *prior, "redeclared here", "first declared here"))
            }

            ParseError::ReservedExternFnName { span, .. } => base
                .with_labels(primary_only(*span))
                .with_notes(vec![
                    "a call by this name reaches the built-in, so the extern function would never run".into(),
                ]),

            ParseError::DuplicateDirective { span, prior, .. } => base.with_labels(dup_labels(
                *span,
                *prior,
                "duplicate directive",
                "first directive here",
            )),

            ParseError::DuplicateAttribute { span, prior, .. } => base.with_labels(dup_labels(
                *span,
                *prior,
                "duplicate attribute here",
                "first declared here",
            )),

            ParseError::UndeclaredInDirective { span, name, .. } => base
                .with_labels(primary_only(*span))
                .with_notes(vec![format!(
                    "add a `.decl {name}(...)` before this directive"
                )]),

            ParseError::UndeclaredInRule { span, name }
            | ParseError::UndeclaredInFact { span, name } => base
                .with_labels(primary_only(*span))
                .with_notes(vec![format!(
                    "add a matching `.decl {name}(...)` declaration, or remove the reference"
                )]),

            ParseError::CircularInclude { span, chain, .. } => {
                let mut diag = base.with_labels(primary_only(*span));
                if !chain.is_empty() {
                    let shown: Vec<String> = chain.iter().map(|p| p.display().to_string()).collect();
                    diag = diag.with_notes(vec![format!("include chain: {}", shown.join(" -> "))]);
                }
                diag
            }

            ParseError::DuplicateTypeDecl { span, prior, .. } => base.with_labels(dup_labels(
                *span,
                *prior,
                "redeclared here",
                "first declared here",
            )),

            ParseError::UnknownTypeParent { span, parent, .. } => base
                .with_labels(primary_only(*span))
                .with_notes(vec![format!(
                    "declare `{parent}` with a `.type {parent} = ...` (or `<:`)"
                )]),

            ParseError::CircularTypeDecl { span, name, others } => {
                let mut label_vec = primary_only(*span);
                for (other, other_name) in others {
                    let label = secondary_label(*other);
                    let message = format!("the cycle passes through `{other_name}`, declared here");
                    label_vec.extend(label.map(|l| l.with_message(message)));
                }
                base.with_labels(label_vec).with_notes(vec![format!(
                    "`.type {name}` refers transitively to itself; break the cycle"
                )])
            }

            ParseError::UnknownAttributeType { span, name }
            | ParseError::UnknownExternFnType { span, name, .. } => base
                .with_labels(primary_only(*span))
                .with_notes(vec![format!(
                    "either use a built-in primitive or add `.type {name} = ...`"
                )]),

            ParseError::UnknownComponent { span, name } => base
                .with_labels(primary_only(*span))
                .with_notes(vec![format!(
                    "declare `{name}` with a `.comp {name} {{ ... }}` block"
                )]),

            ParseError::CircularInheritance { span, name } => base
                .with_labels(primary_only(*span))
                .with_notes(vec![format!(
                    "`.comp {name}` inherits transitively from itself; break the cycle"
                )]),

            ParseError::CircularInstantiation { span, root, name } => base
                .with_labels(dup_labels(
                    *span,
                    *root,
                    "instantiated again here",
                    "expansion starts at this `.init`",
                ))
                .with_notes(vec![format!(
                    "this `.init` is in an instance of `{name}` with the same type arguments, so expanding it never ends; break the cycle"
                )]),

            ParseError::InstantiationTooDeep { span, root, name } => base
                .with_labels(dup_labels(
                    *span,
                    *root,
                    "nested too deep here",
                    "expansion starts at this `.init`",
                ))
                .with_notes(vec![format!(
                    "this `.init` of `{name}` is reached through a chain of nested `.init`s; nest fewer instances"
                )]),

            ParseError::ComponentArityMismatch { span, .. } => {
                base.with_labels(primary_only(*span))
            }

            ParseError::UnresolvedQualifiedRef { span, path } => base
                .with_labels(primary_only(*span))
                .with_notes(vec![format!(
                    "the first segment of `{path}` must be either a nested `.init` instance in this component or a bound type-parameter"
                )]),

            ParseError::OverridableOutsideComp { span, name } => base
                .with_labels(primary_only(*span))
                .with_notes(vec![format!(
                    "remove `overridable` from this top-level `.decl {name}`, or move the declaration inside a `.comp` body"
                )]),

            ParseError::OverrideUnknownRelation { span, name } => base
                .with_labels(primary_only(*span))
                .with_notes(vec![format!(
                    "no inherited `.decl {name}(...) overridable` was found in any parent component"
                )]),

            ParseError::OverrideOfNonOverridable { span, prior, name } => base.with_labels(dup_labels(
                *span,
                *prior,
                "override target is not `overridable`",
                "declared without `overridable` here",
            )).with_notes(vec![format!(
                "add `overridable` to the parent `.decl {name}` to allow this override"
            )]),

            ParseError::OverrideRedeclaresRelation { span, prior, name } => base.with_labels(dup_labels(
                *span,
                *prior,
                "`.override` here",
                "relation redeclared in this comp here",
            )).with_notes(vec![format!(
                "`.override {name}` may only target an inherited relation; drop the local `.decl {name}` from this comp"
            )]),

            ParseError::PlanArityMismatch { span, expected, .. } => base
                .with_labels(primary_only(*span))
                .with_notes(vec![format!(
                    "supply exactly {expected} 1-based index(es), one per positive body atom"
                )]),

            ParseError::PlanIndexOutOfRange { span, max, .. } => base
                .with_labels(primary_only(*span))
                .with_notes(vec![format!(
                    "use a 1-based index in 1..={max} (the rule has {max} positive atom(s))"
                )]),

            ParseError::PlanDuplicateIndex { span, .. } => base
                .with_labels(primary_only(*span))
                .with_notes(vec![
                    "`.plan` must be a permutation: each positive-atom index appears exactly once"
                        .into(),
                ]),

            ParseError::TupleFieldUnknownType {
                span, field_type, ..
            } => base.with_labels(primary_only(*span)).with_notes(vec![format!(
                "either use a built-in primitive or declare `{field_type}` with a `.type`"
            )]),

            ParseError::RecursiveTuple { span, name } => base
                .with_labels(primary_only(*span))
                .with_notes(vec![format!(
                    "`{name}` references its own type; recursive tuples (cons-lists / trees) are not supported"
                )]),

            ParseError::SubtypeOfTuple { span, parent, .. } => base
                .with_labels(primary_only(*span))
                .with_notes(vec![format!(
                    "`{parent}` is a tuple type; use `=` to alias it instead of `<:` to subtype it"
                )]),

            ParseError::SubtypeOfUnion { span, parent, .. } => base
                .with_labels(primary_only(*span))
                .with_notes(vec![format!(
                    "`{parent}` is a union type; subtype one of its members instead"
                )]),

            ParseError::TupleSubtypeDecl { span, .. } => base
                .with_labels(primary_only(*span))
                .with_notes(vec![
                    "tuples cannot be subtyped; define the tuple with `=`".into(),
                ]),

            ParseError::UnionSubtypeDecl { span, .. } => base
                .with_labels(primary_only(*span))
                .with_notes(vec![
                    "`<:` names one parent; define the union with `=`".into(),
                ]),

            ParseError::UnionOfTuple { span, .. } => base
                .with_labels(primary_only(*span))
                .with_notes(vec![
                    "a union's members are scalar types: primitives, subtypes, and other unions"
                        .into(),
                ]),

            ParseError::AdtSubtypeDecl { span, .. } => base
                .with_labels(primary_only(*span))
                .with_notes(vec![
                    "`<:` names one parent; define the data type with `=`".into(),
                ]),

            ParseError::AdtFieldUnknownType {
                span, field_type, ..
            } => base.with_labels(primary_only(*span)).with_notes(vec![format!(
                "either use a built-in primitive or declare `{field_type}` with a `.type`"
            )]),

            ParseError::AdtFieldTuple { span, .. } => base
                .with_labels(primary_only(*span))
                .with_notes(vec![
                    "a field is a primitive, a subtype or union of one, or another algebraic data type"
                        .into(),
                ]),

            ParseError::VariantPatternType {
                span,
                expected,
                found,
                ..
            } => base.with_labels(labels(
                *span,
                format!("the value it is matched against is a `{found}`, not a `{expected}`"),
            )),

            ParseError::VariantArity {
                span,
                variant,
                expected,
                found,
            } => base.with_labels(labels(
                *span,
                format!("`{variant}` has {expected} field(s), got {found}"),
            )),

            ParseError::VariantFieldType {
                span,
                expected,
                found,
                ..
            } => base.with_labels(labels(
                *span,
                format!("expected `{expected}`, got `{found}`"),
            )),

            ParseError::AdtInComponent { span, .. } => base
                .with_labels(primary_only(*span))
                .with_notes(vec![
                    "declare the type outside the component, whose body may still name it".into(),
                ]),

            ParseError::DuplicateVariant { span, prior, .. } => base
                .with_labels(dup_labels(
                    *span,
                    *prior,
                    "redeclared here",
                    "first declared here",
                ))
                .with_notes(vec![
                    "a variant is named without its type, so no two types may share one".into(),
                ]),

            ParseError::ReservedAdtName { span, name } => {
                let notes: Vec<String> = if name.starts_with('_') {
                    vec![
                        "the generated code declares this name in Rust, and keeps the names that begin with `_` for itself".into(),
                    ]
                } else {
                    vec![
                        "the generated code declares this name in Rust, and the word is a Rust keyword or built-in type".into(),
                        "another case of the word is free, as `Type` is".into(),
                    ]
                };
                base.with_labels(primary_only(*span)).with_notes(notes)
            }

            ParseError::SubtypeOfAdt { span, parent, .. } => base
                .with_labels(primary_only(*span))
                .with_notes(vec![format!(
                    "`{parent}` is an algebraic data type; use `=` to alias it instead of `<:` to subtype it"
                )]),

            ParseError::UnionOfAdt { span, .. } => base
                .with_labels(primary_only(*span))
                .with_notes(vec![
                    "a union's members are scalar types: primitives, subtypes, and other unions"
                        .into(),
                ]),

            ParseError::UnknownVariant { span, variant } => base
                .with_labels(labels(*span, format!("no type declares a variant `{variant}`")))
                .with_notes(vec![format!(
                    "add `.type ... = {variant} {{}} | ...`; a variant's name is spelled exactly as declared"
                )]),

            ParseError::UnionRootMismatch { span, .. } => base
                .with_labels(primary_only(*span))
                .with_notes(vec![
                    "every member of a union must lower to the same primitive".into(),
                ]),

            ParseError::RelationTooWide { span, .. } => base
                .with_labels(primary_only(*span))
                .with_notes(vec![
                    "split the relation into narrower ones that share a key".into(),
                ]),

            ParseError::TupleTooWide { span, .. } => base
                .with_labels(primary_only(*span))
                .with_notes(vec!["nest some of the fields in a tuple type of their own".into()]),

            ParseError::TupleLiteralTooWide { span, .. } => base
                .with_labels(primary_only(*span))
                .with_notes(vec!["nest some of the fields in a tuple of their own".into()]),

            ParseError::TupleInInput { span, name } => base
                .with_labels(primary_only(*span))
                .with_notes(vec![format!(
                    "tuples are constructed by rules, not read from facts; remove `.input {name}` \
                     or change the column to a non-tuple type"
                )]),

            ParseError::UnknownInputIo { span, .. } => base
                .with_labels(primary_only(*span))
                .with_notes(vec![
                    "`IO=` selects the storage: \"file\" reads a delimited text file, \
                     \"command\" takes `put` tuples only, \"sqlite\" reads a database"
                        .into(),
                ]),

            ParseError::InvalidDelimiter { span, .. } => base
                .with_labels(primary_only(*span))
                .with_notes(vec![
                    "a delimiter is one ASCII character, written as a string literal: \
                     a tab is \"\\t\". A newline cannot delimit cells because the reader \
                     consumes it to end the line"
                        .into(),
                ]),

            ParseError::UnknownOutputIo { span, .. } => base
                .with_labels(primary_only(*span))
                .with_notes(vec![
                    "`IO=` selects the storage: \"file\" writes a delimited text file, \
                     \"sqlite\" writes a database table. Use the compiler's output \
                     directory to choose where rows go"
                        .into(),
                ]),

            ParseError::InvalidOrderBy { span, relation, .. } => base
                .with_labels(primary_only(*span))
                .with_notes(vec![format!(
                    "an `order_by` lists columns of `{relation}` by name, each optionally \
                     followed by ASC or DESC: order_by=\"b DESC, a\""
                )]),

            ParseError::InvalidLimit { span, .. } => base
                .with_labels(primary_only(*span))
                .with_notes(vec![
                    "a `limit` is a row count, written as a string literal: limit=\"10\"".into(),
                ]),

            ParseError::LimitWithoutOrderBy { span, .. } => base
                .with_labels(primary_only(*span))
                .with_notes(vec![
                    "add an `order_by` so the rows that survive the limit are the same \
                     on every run"
                        .into(),
                ]),

            ParseError::Syntax { span, .. }
            | ParseError::BuiltinArity { span, .. }
            | ParseError::GroundRuleNotConst { span }
            | ParseError::IncludeIo { span, .. } => base.with_labels(primary_only(*span)),
            ParseError::TypeMismatch {
                var,
                first_ty,
                first_span,
                later_ty,
                later_span,
            } => {
                let mut label_vec = Vec::new();
                if let Some(l) = primary_label(*later_span) {
                    label_vec.push(l.with_message(format!("`{var}` used as `{later_ty}` here")));
                }
                if let Some(l) = secondary_label(*first_span) {
                    label_vec
                        .push(l.with_message(format!("`{var}` first bound as `{first_ty}`")));
                }
                base.with_labels(label_vec).with_notes(vec![
                    "a variable's type is fixed by its first positive-atom occurrence; \
                     all later uses must agree"
                        .into(),
                ])
            }

            ParseError::ArithmeticTypeMismatch { span, left, right } => {
                base.with_labels(labels(
                    *span,
                    format!("`{left}` and `{right}` cannot be combined"),
                ))
            }

            ParseError::ArithmeticOpNotAllowed { span, op, ty } => base
                .with_labels(labels(*span, format!("`{op}` cannot apply to `{ty}`")))
                .with_notes(vec![
                    "numeric operators (`+`, `-`, `*`, `/`, `%`, `^`) require numeric factors; \
                     bitwise operators (`band`, `bor`, `bxor`, `bshl`, `bshr`, `bshru`) require \
                     integers; `cat` requires strings; `bool` has no arithmetic"
                        .into(),
                ]),

            ParseError::ComparisonTypeMismatch {
                span, left, right, ..
            } => base.with_labels(labels(
                *span,
                format!("`{left}` cannot be compared with `{right}`"),
            )),

            ParseError::ComparisonOpNotAllowed { span, op, ty } => base
                .with_labels(labels(*span, format!("`{op}` cannot apply to `{ty}`")))
                .with_notes(vec![
                    "ordering comparisons (`<`, `<=`, `>`, `>=`) require numeric or \
                     string operands; `=` and `!=` work on any matching types"
                        .into(),
                ]),

            ParseError::UndeclaredUdf { span, name } => base
                .with_labels(labels(*span, format!("`{name}` is never declared")))
                .with_notes(vec![format!(
                    "add a matching `.extern fn {name}(...): ...` declaration, \
                     or remove the call"
                )]),

            ParseError::UdfArity {
                span,
                name,
                expected,
                found,
            } => base.with_labels(labels(
                *span,
                format!("`{name}` expects {expected} argument(s), got {found}"),
            )),

            ParseError::UdfArgType {
                span,
                name,
                param,
                expected,
                found,
            } => base.with_labels(labels(
                *span,
                format!("`{name}` param `{param}`: expected `{expected}`, got `{found}`"),
            )),

            ParseError::BuiltinArgType {
                span,
                op,
                arg_index,
                expected,
                found,
            } => {
                let expected = builtin_param_types(*op, *arg_index, expected);
                base.with_labels(labels(
                    *span,
                    format!(
                        "built-in `{op}` arg {arg_index}: expected `{expected}`, got `{found}`"
                    ),
                ))
            }

            ParseError::OrdLiteralWidth { span } => base
                .with_labels(labels(*span, "this literal has no width"))
                .with_notes(vec![
                    "ord numbers a tuple among the tuples of its type, and that \
                     type includes the width of each field. Give the literal a \
                     width with a cast, such as `as(1, int64)`."
                        .to_string(),
                ]),

            ParseError::OrdRequiresStrIntern { span } => base
                .with_labels(labels(*span, "`ord` used here"))
                .with_notes(vec![
                    "ord returns the symbol's intern key: a unique per-string \
                     integer that only exists when strings are interned. Compile \
                     with `--str-intern` (binary mode) or `.string_intern(true)` \
                     (library mode) to use it."
                        .into(),
                ]),

            ParseError::TupleDestructure { span, detail }
            | ParseError::TupleConstruct { span, detail } => {
                base.with_labels(labels(*span, detail.clone()))
            }

            ParseError::AggregationInputNotNumeric { span, op, ty } => {
                base.with_labels(labels(
                    *span,
                    format!("`{op}` requires a numeric column but found `{ty}`"),
                ))
            }

            ParseError::HeadColumnType {
                span,
                rel,
                col,
                expected,
                found,
            } => base.with_labels(labels(
                *span,
                format!("`{rel}` column {col} expects `{expected}`, got `{found}`"),
            )),

            ParseError::HeadArity {
                span,
                rel,
                expected,
                found,
            }
            | ParseError::AtomArity {
                span,
                rel,
                expected,
                found,
            } => base.with_labels(labels(
                *span,
                format!("`{rel}` expects {expected} column(s), got {found}"),
            )),

            ParseError::LiteralColumnMismatch {
                span,
                literal,
                expected,
            } => base.with_labels(labels(
                *span,
                format!("`{literal}` does not fit `{expected}`"),
            )),

            ParseError::GroupedPlaceholder { span } => base
                .with_labels(primary_only(*span))
                .with_notes(vec![
                    "a 1-tuple that ignores its component is `(_,)`; grouping needs an expression"
                        .into(),
                ]),

            ParseError::InvalidStringLiteral { span, reason } => {
                base.with_labels(labels(*span, reason.clone()))
            }

            ParseError::LiteralOutOfRange {
                span,
                literal,
                target,
            } => base.with_labels(labels(
                *span,
                format!("`{literal}` is out of range for `{target}`"),
            )),

            ParseError::SubtypeMismatch {
                var,
                first_ty,
                first_span,
                later_ty,
                later_span,
            } => {
                let mut label_vec = Vec::new();
                if let Some(l) = primary_label(*later_span) {
                    label_vec.push(l.with_message(format!("`{var}` used as `{later_ty}` here")));
                }
                if let Some(l) = secondary_label(*first_span) {
                    label_vec.push(l.with_message(format!("`{var}` bound as `{first_ty}` here")));
                }
                base.with_labels(label_vec).with_notes(vec![
                    "sibling subtypes of the same primitive are intentionally incompatible, \
                     and two unions join only through the types both hold; \
                     wrap one side with `as(expr, OtherType)` if you really mean to join them"
                        .into(),
                ])
            }

            ParseError::ComparisonSubtypeMismatch {
                span,
                left_ty,
                right_ty,
            } => base
                .with_labels(labels(
                    *span,
                    format!("`{left_ty}` and `{right_ty}` have no common subtype"),
                ))
                .with_notes(vec![
                    "wrap one side with `as(expr, OtherType)` to assert they should compare".into(),
                ]),

            ParseError::HeadSubtypeMismatch {
                span,
                rel,
                col,
                expected,
                found,
            } => base
                .with_labels(labels(
                    *span,
                    format!("`{rel}` column {col} expects `{expected}`, found `{found}`"),
                ))
                .with_notes(vec![
                    "head columns allow implicit widening (subtype -> parent), \
                     but narrowing (parent -> subtype) requires `as(expr, TargetType)`"
                        .into(),
                ]),

            ParseError::VariantFieldSubtype {
                span,
                expected,
                found,
                ..
            }
            | ParseError::UdfArgSubtype {
                span,
                expected,
                found,
                ..
            } => base.with_labels(labels(
                *span,
                format!("expected `{expected}`, found `{found}`"),
            )),

            ParseError::IllegalCast { span, from, to } => base
                .with_labels(labels(*span, format!("`{from}` cannot be cast to `{to}`")))
                .with_notes(vec![
                    "`as()` only casts within the same primitive root \
                     (e.g. between two `<: number` subtypes)"
                        .into(),
                ]),

            ParseError::UnknownCastType { span, name } => base
                .with_labels(labels(*span, format!("`{name}` is not a declared type")))
                .with_notes(vec![format!(
                    "use a built-in primitive or add `.type {name} = ...` (or `<:`)"
                )]),

            ParseError::UnknownHeadVariable {
                head_span,
                rule_span,
                var,
            } => base
                .with_labels(dup_labels(
                    *head_span,
                    *rule_span,
                    &format!(
                        "`{var}` is referenced here but never bound by a positive body atom \
                         or an aggregate"
                    ),
                    "in this rule",
                ))
                .with_notes(vec![
                    "every variable in the rule head must appear in a positive body \
                     atom or be an aggregate's value, so it is determined during evaluation"
                        .into(),
                ]),

            ParseError::UnboundNegatedVariant {
                variant_span,
                rule_span,
                var,
                ..
            } => base
                .with_labels(dup_labels(
                    *variant_span,
                    *rule_span,
                    &format!("`{var}` has no value here"),
                    "in this rule",
                ))
                .with_notes(vec![
                    "a negated atom binds nothing, so a variant in it is a value to look up: \
                     a positive atom or an aggregate has to bind each variable in it"
                        .into(),
                    "to test that no such value is there, match it in a rule of its own and \
                     negate that rule's relation"
                        .into(),
                ]),

            ParseError::UnsafeVariable {
                predicate_span,
                rule_span,
                var,
                ..
            } => base
                .with_labels(dup_labels(
                    *predicate_span,
                    *rule_span,
                    &format!("`{var}` is never bound in a positive atom or an aggregate"),
                    "in this rule",
                ))
                .with_notes(vec![
                    "every variable in a body predicate must also appear in a \
                     positive atom or be an aggregate's value, so the set of tuples it \
                     ranges over is finite"
                        .into(),
                ]),

            ParseError::UnboundAggregateVariable {
                span,
                rule_span,
                var,
            } => base
                .with_labels(dup_labels(
                    *span,
                    *rule_span,
                    &format!("`{var}` is read here but nothing binds it"),
                    "in this rule",
                ))
                .with_notes(vec![
                    "bind it with an atom inside the aggregate's body, or outside the \
                     aggregate to read the same value for every match"
                        .into(),
                ]),

            ParseError::UngroundedAggregateVariable {
                span,
                rule_span,
                var,
            } => base
                .with_labels(dup_labels(
                    *span,
                    *rule_span,
                    &format!("`{var}` is shared with the rest of the rule here"),
                    "in this rule",
                ))
                .with_notes(vec![format!(
                    "bind `{var}` with a positive atom outside the aggregate, so each value \
                     selects one group; if the aggregate is to range over it instead, \
                     rename it inside the aggregate"
                )]),

            ParseError::FixedAggregateTarget {
                span,
                rule_span,
                target,
            } => base
                .with_labels(dup_labels(
                    *span,
                    *rule_span,
                    &format!("every variable of `{target}` is bound outside this aggregate"),
                    "in this rule",
                ))
                .with_notes(vec![
                    "name a variable the aggregate's own body binds, so the target varies \
                     over its matches"
                        .into(),
                ]),

            ParseError::EmptyAggregateBraces { span, rule_span } => base
                .with_labels(dup_labels(
                    *span,
                    *rule_span,
                    "these braces read nothing",
                    "in this rule",
                ))
                .with_notes(vec![
                    "read a relation inside the braces, or a variable the rule binds outside \
                     them"
                        .into(),
                ]),

            ParseError::AggregateCycle { span, through } => {
                let mut cycle = labels(*span, "this aggregate needs its own value");
                let through = through.iter().filter_map(|&span| secondary_label(span));
                cycle.extend(through.map(|label| label.with_message("through this aggregate")));
                base.with_labels(cycle).with_notes(vec![
                    "an aggregate is computed once every value it reads is known".into(),
                ])
            }

            ParseError::MultipleSemilatticeColumns { span, .. } => base
                .with_labels(primary_only(*span))
                .with_notes(vec![
                    "keep one semilattice column, and give each other merged value a \
                     relation of its own"
                        .into(),
                ]),

            ParseError::SemilatticeColumnType { span, semilattice, .. } => base
                .with_labels(primary_only(*span))
                .with_notes(vec![format!(
                    "`{semilattice}<T>` needs a numeric or string `T`, or a tuple of such types"
                )]),

            ParseError::MultipleChoiceDomains { span, .. } => base
                .with_labels(labels(*span, "a second domain"))
                .with_notes(vec![
                    "to key the choice by several columns together, list them in one domain: \
                     `choice-domain (a, b)`"
                        .into(),
                ]),

            ParseError::UnknownChoiceColumn { span, relation, .. } => base
                .with_labels(primary_only(*span))
                .with_notes(vec![format!(
                    "a choice domain names columns of `.decl {relation}`"
                )]),

            ParseError::DuplicateChoiceColumn { span, prior, .. } => base.with_labels(dup_labels(
                *span,
                *prior,
                "named again here",
                "first named here",
            )),

            ParseError::UnknownSemilatticeType { span, name, .. } => base
                .with_labels(primary_only(*span))
                .with_notes(vec![format!(
                    "either use a built-in primitive or add `.type {name} = ...`"
                )]),

            ParseError::UndeclaredSemilattice { span, name, .. } => base
                .with_labels(primary_only(*span))
                .with_notes(vec![format!(
                    "use `min` or `max`, or add `.extern semilattice {name}<T>`"
                )]),

            ParseError::SemilatticeTypeMismatch { span, declared, .. } => {
                base.with_labels(dup_labels(*span, *declared, "merged here", "declared here"))
            }

            ParseError::SemilatticeWithChoiceDomain { span, .. } => base
                .with_labels(primary_only(*span))
                .with_notes(vec![
                    "keep the semilattice column or the choice domain, and derive the other \
                     merge into a relation of its own"
                        .into(),
                ]),

            ParseError::MutabilityOnDerivedRelation { span, name, mutability } => base
                .with_labels(primary_only(*span))
                .with_notes(vec![format!(
                    "remove `{mutability}` from `.decl {name}`, or give it an `.input` or inline facts"
                )]),

            ParseError::SqliteOutputCollision { span, prior, .. } => base
                .with_labels(dup_labels(
                    *span,
                    *prior,
                    "presented by a view of this name",
                    "stored in a table of that name",
                ))
                .with_notes(vec![
                    "rename one relation, or write them to different databases".into(),
                ]),

            ParseError::SqliteOutputReserved { span, .. } => base
                .with_labels(labels(*span, "stored in a table named `__SymbolTable`"))
                .with_notes(vec!["rename the relation".into()]),

            // Program-wide: no span to point at.
            ParseError::NoOutput => base.with_notes(vec![
                "add `.output <relation>` to write a relation's rows, or \
                 `.printsize <relation>` to report its size"
                    .into(),
            ]),
        }
    }

    fn is_internal(&self) -> bool {
        matches!(self, ParseError::Internal(_))
    }
}

/// Produce a `ParseError::Internal` for a violated internal invariant: an
/// "impossible" state an earlier stage should have guaranteed.
///
/// Use this instead of an `.expect`/`panic!` at sites the grammar or an
/// earlier pass makes unreachable: a Pest token the grammar guarantees
/// (`"atom_rule always contains relation_name"`), or a type-check invariant
/// (`"subtype pass: atom already declared"`). If such a site ever trips, it's
/// a FlowLog bug, not a user error.
pub fn grammar_bug(detail: impl Into<String>) -> ParseError {
    ParseError::Internal(InternalError::new("parser", detail, BUG_URL))
}

#[cfg(test)]
mod tests {
    use flowlog_common::SourceMap;
    use flowlog_common::emit;

    use super::*;

    fn make_sm_with(text: &str) -> (SourceMap, FileId) {
        let mut sm = SourceMap::new();
        let f = sm.add("t.dl".into(), text.into());
        (sm, f)
    }

    fn render(err: ParseError, sm: &SourceMap) -> String {
        let mut buf: Vec<u8> = Vec::new();
        emit(&err, sm, &mut buf).unwrap();
        String::from_utf8(buf).unwrap()
    }

    /// `ord` takes a tuple as well as a symbol, so its diagnostic lists both.
    #[test]
    fn ord_argument_type_error_names_tuple() {
        let (sm, f) = make_sm_with("Out(ord(n)) :- In(n).\n");
        let out = render(
            ParseError::BuiltinArgType {
                span: Span::new(f, 8, 9),
                op: BuiltinOperator::Ord,
                arg_index: 0,
                expected: vec![DataType::String],
                found: DataType::Int32,
            },
            &sm,
        );
        assert!(
            out.contains("built-in `ord` argument 0 expects `string | tuple`"),
            "got: {out}"
        );
    }

    #[test]
    fn ord_literal_width_error_says_how_to_give_a_width() {
        let (sm, f) = make_sm_with("Out(ord((x, 1))) :- In(x).\n");
        let out = render(
            ParseError::OrdLiteralWidth {
                span: Span::new(f, 12, 13),
            },
            &sm,
        );
        assert!(
            out.contains("built-in `ord` cannot number a literal of unknown width"),
            "got: {out}"
        );
        assert!(out.contains("as(1, int64)"), "got: {out}");
    }

    #[test]
    fn duplicate_decl_labels_both_sites() {
        let (sm, f) = make_sm_with(".decl Foo(x: int)\n.decl Foo(y: int)\n");
        let out = render(
            ParseError::DuplicateDecl {
                span: Span::new(f, 24, 27),
                prior: Span::new(f, 6, 9),
                name: "Foo".into(),
            },
            &sm,
        );
        assert!(out.contains("duplicate declaration"), "got: {out}");
        assert!(out.contains("redeclared here"), "got: {out}");
        assert!(out.contains("first declared here"), "got: {out}");
    }

    #[test]
    fn circular_type_decl_labels_each_declaration_of_the_cycle() {
        let (sm, f) = make_sm_with(".type A <: B\n.type B = A\n");
        let out = render(
            ParseError::CircularTypeDecl {
                span: Span::new(f, 0, 12),
                name: "A".into(),
                others: vec![(Span::new(f, 13, 24), "B".into())],
            },
            &sm,
        );
        assert!(
            out.contains("circular `.type` declaration involving `A`"),
            "got: {out}"
        );
        assert!(
            out.contains("the cycle passes through `B`, declared here"),
            "got: {out}"
        );
    }

    #[test]
    fn circular_instantiation_labels_the_init_and_where_expansion_starts() {
        let (sm, f) = make_sm_with(".comp Loop { .init next = Loop }\n.init a = Loop\n");
        let out = render(
            ParseError::CircularInstantiation {
                span: Span::new(f, 13, 30),
                root: Span::new(f, 33, 47),
                name: "Loop".into(),
            },
            &sm,
        );
        assert!(out.contains("instantiated again here"), "got: {out}");
        assert!(
            out.contains("expansion starts at this `.init`"),
            "got: {out}"
        );
    }

    #[test]
    fn instantiation_too_deep_labels_the_init_and_where_expansion_starts() {
        let (sm, f) = make_sm_with(".comp C1 { .init next = C2 }\n.init a = C1\n");
        let out = render(
            ParseError::InstantiationTooDeep {
                span: Span::new(f, 11, 26),
                root: Span::new(f, 29, 41),
                name: "C2".into(),
            },
            &sm,
        );
        assert!(out.contains("nested more than 100 deep"), "got: {out}");
        assert!(out.contains("nested too deep here"), "got: {out}");
        assert!(
            out.contains("expansion starts at this `.init`"),
            "got: {out}"
        );
    }

    #[test]
    fn duplicate_extern_fn_labels_both_sites() {
        let (sm, f) =
            make_sm_with(".extern fn foo(x: int64) -> int64\n.extern fn foo(y: int64) -> int64\n");
        let out = render(
            ParseError::DuplicateExternFn {
                span: Span::new(f, 34, 67),
                prior: Span::new(f, 0, 33),
                name: "foo".into(),
            },
            &sm,
        );
        assert!(
            out.contains("duplicate declaration of extern function"),
            "got: {out}"
        );
        assert!(out.contains("redeclared here"), "got: {out}");
        assert!(out.contains("first declared here"), "got: {out}");
    }

    #[test]
    fn reserved_extern_fn_name_says_the_built_in_would_win() {
        let (sm, f) = make_sm_with(".extern fn strlen(s: string) -> int32\n");
        let out = render(
            ParseError::ReservedExternFnName {
                span: Span::new(f, 0, 37),
                name: "strlen".into(),
            },
            &sm,
        );
        assert!(
            out.contains("`strlen` is a built-in function"),
            "got: {out}"
        );
        assert!(out.contains("would never run"), "got: {out}");
    }

    #[test]
    fn undeclared_in_directive_includes_help_note() {
        let (sm, f) = make_sm_with(".input Bar(filename=\"b.csv\")\n");
        let out = render(
            ParseError::UndeclaredInDirective {
                span: Span::new(f, 7, 10),
                kind: DirectiveKind::Input,
                name: "Bar".into(),
            },
            &sm,
        );
        assert!(out.contains(".input"), "got: {out}");
        assert!(out.contains("undeclared"), "got: {out}");
        assert!(out.contains("add a `.decl Bar"), "got: {out}");
    }

    /// The note names the semilattice the column was declared with, not every
    /// kind there is.
    #[test]
    fn semilattice_column_type_note_names_the_declared_semilattice() {
        let (sm, f) = make_sm_with(".decl R(k: int32, v: max<bool>)\n");
        let out = render(
            ParseError::SemilatticeColumnType {
                span: Span::new(f, 6, 7),
                relation: "R".into(),
                column: "v".into(),
                semilattice: Semilattice::Max,
                ty: DataType::Bool,
            },
            &sm,
        );
        assert!(
            out.contains("`max<T>` needs a numeric or string `T`, or a tuple of such types"),
            "got: {out}"
        );
        assert!(!out.contains("min<T>"), "got: {out}");
    }

    #[test]
    fn undeclared_semilattice_note_shows_the_declaration_to_add() {
        let (sm, f) = make_sm_with(".decl R(k: int32, v: join<int32>)\n");
        let out = render(
            ParseError::UndeclaredSemilattice {
                span: Span::new(f, 6, 7),
                relation: "R".into(),
                column: "v".into(),
                name: "join".into(),
            },
            &sm,
        );
        assert!(
            out.contains("use `min` or `max`, or add `.extern semilattice join<T>`"),
            "got: {out}"
        );
    }

    #[test]
    fn semilattice_type_mismatch_labels_the_relation_and_the_declaration() {
        let (sm, f) =
            make_sm_with(".extern semilattice join<int64>\n.decl R(k: int32, v: join<int32>)\n");
        let out = render(
            ParseError::SemilatticeTypeMismatch {
                span: Span::new(f, 38, 39),
                declared: Span::new(f, 0, 31),
                relation: "R".into(),
                column: "v".into(),
                ty: "int32".into(),
                merged: "int64".into(),
            },
            &sm,
        );
        assert!(
            out.contains("has the type `int32`, but its semilattice merges `int64`"),
            "got: {out}"
        );
        assert!(out.contains("merged here"), "got: {out}");
        assert!(out.contains("declared here"), "got: {out}");
    }

    /// The notes give the reason that reserves the name, not the other.
    #[test]
    fn reserved_adt_name_notes_say_why_the_name_is_reserved() {
        let (sm, f) = make_sm_with(".type _serde = Only {}\n");
        let underscore = render(
            ParseError::ReservedAdtName {
                span: Span::new(f, 6, 12),
                name: "_serde".into(),
            },
            &sm,
        );
        assert!(underscore.contains("begin with `_`"), "got: {underscore}");
        assert!(!underscore.contains("Rust keyword"), "got: {underscore}");

        let (sm, f) = make_sm_with(".type type = Only {}\n");
        let keyword = render(
            ParseError::ReservedAdtName {
                span: Span::new(f, 6, 10),
                name: "type".into(),
            },
            &sm,
        );
        assert!(keyword.contains("Rust keyword"), "got: {keyword}");
        assert!(!keyword.contains("begin with `_`"), "got: {keyword}");
    }

    #[test]
    fn internal_variant_renders_bug_note() {
        let (sm, _) = make_sm_with("");
        let out = render(grammar_bug("ghosts in the AST"), &sm);
        assert!(out.contains("bug"), "got: {out}");
        assert!(out.contains("ghosts in the AST"), "got: {out}");
        assert!(out.contains(BUG_URL), "got: {out}");
    }

    /// A grammar failure is mapped to `ParseError::Syntax` by `syntax_from_pest`.
    #[test]
    fn syntax_from_pest_maps_grammar_failure_to_syntax() {
        use pest::Parser as _;

        let err = crate::FlowLogParser::parse(Rule::main_grammar, ".decl edge(x: number")
            .expect_err("a malformed `.decl` should fail the grammar");
        assert!(matches!(
            ParseError::syntax_from_pest(&err, FileId::new(0)),
            ParseError::Syntax { .. }
        ));
    }

    #[test]
    fn unknown_head_variable_labels_head_and_rule() {
        let (sm, f) = make_sm_with("Out(x) :- Edge(y, z).\n");
        let out = render(
            ParseError::UnknownHeadVariable {
                head_span: Span::new(f, 0, 6),
                rule_span: Span::new(f, 0, 21),
                var: "x".into(),
            },
            &sm,
        );
        assert!(out.contains("unknown head variable `x`"), "got: {out}");
        assert!(out.contains("never bound"), "got: {out}");
        assert!(out.contains("in this rule"), "got: {out}");
    }

    #[test]
    fn unsafe_variable_labels_predicate_and_rule() {
        let (sm, f) = make_sm_with("Safe(n) :- Person(i, n), !Blocked(other).\n");
        let out = render(
            ParseError::UnsafeVariable {
                kind: UnsafePredicateKind::Negation,
                predicate: "!Blocked(other)".into(),
                predicate_span: Span::new(f, 25, 40),
                rule_span: Span::new(f, 0, 41),
                var: "other".into(),
            },
            &sm,
        );
        assert!(
            out.contains("unsafe variable `other` in negated atom `!Blocked(other)`"),
            "got: {out}"
        );
        assert!(out.contains("never bound in a positive atom"), "got: {out}");
        assert!(out.contains("in this rule"), "got: {out}");
    }

    /// The label names the unbound part of the variant, and a note says
    /// how to test that no such value is there.
    #[test]
    fn unbound_negated_variant_labels_the_variant_and_notes_the_way_out() {
        let (sm, f) = make_sm_with("Safe(x) :- Lit(x), !Vals(x, $Cst(_)).\n");
        let out = render(
            ParseError::UnboundNegatedVariant {
                variant: "$Cst(_)".into(),
                variant_span: Span::new(f, 29, 36),
                rule_span: Span::new(f, 0, 38),
                var: Variable::Anonymous(0),
            },
            &sm,
        );
        assert!(
            out.contains("variant `$Cst(_)` in a negated atom holds `_`, which nothing binds"),
            "got: {out}"
        );
        assert!(out.contains("`_` has no value here"), "got: {out}");
        assert!(out.contains("in a rule of its own"), "got: {out}");
    }
}
