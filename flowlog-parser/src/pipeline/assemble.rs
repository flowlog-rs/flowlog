//! Program assembly: [`assemble`] parses a source and builds its
//! [`Program`].
//!
//! The source is lowered to [`Item`]s in one walk. `inline` expands each
//! component instance into plain items, and an [`Assembler`] takes every
//! item in. `resolve` then checks relation names and applies directives,
//! and `substitute` removes assignments.

mod inline;
mod resolve;
mod substitute;

use std::collections::HashMap;

use flowlog_common::FileId;
use flowlog_common::Span;
use pest::Parser;

use crate::FlowLogParser;
use crate::Item;
use crate::Node;
use crate::Rule;
use crate::ast::BuiltinOperator;
use crate::ast::FlowLogRule;
use crate::declaration::CompDecl;
use crate::declaration::ExternFn;
use crate::declaration::ExternSemilattice;
use crate::declaration::InputDirective;
use crate::declaration::OutputDirective;
use crate::declaration::PrintSizeDirective;
use crate::declaration::Relation;
use crate::declaration::TypeDecl;
use crate::error::ParseError;
use crate::error::grammar_bug;
use crate::program::InlineFact;
use crate::program::Program;
use crate::types::TypeRegistry;

/// Parses a source with its includes already resolved and builds its
/// program.
///
/// A type, a component, or an instance may be named by any item, wherever
/// the two are written, and a `.type` may name any other, an instance's
/// included. Rules keep their source order, with an instance's rules at
/// its `.init`. Top-level relations and facts precede those of instances.
pub(super) fn assemble(source: &str, file: FileId) -> Result<Program, ParseError> {
    // Step 1: parse, then lower the whole tree to items in one walk.
    let mut pairs = FlowLogParser::parse(Rule::main_grammar, source)
        .map_err(|e| ParseError::syntax_from_pest(&e, file))?;
    let root = pairs
        .next()
        .ok_or_else(|| grammar_bug("no parsed rule found"))?;
    let items = lower(Node::new(root, file))?;

    let mut assembler = Assembler::default();
    // Every component by name, which an `.init` or a supertype list looks
    // its definition up in.
    let mut components: HashMap<String, CompDecl> = HashMap::new();
    // Each top-level instance's lowercased name, mapped to the name written.
    // One instance's body may refer to another's members through it.
    let mut instances: HashMap<String, String> = HashMap::new();
    // The top-level relations, held back for step 4.
    let mut declarations: Vec<Relation> = Vec::new();
    // The rules and `.init`s, held back for step 3 in source order.
    let mut ordered: Vec<Item> = Vec::new();

    // Step 2: take in every item that step 3 does not have to place. A
    // component or an instance may be named by an item written before it,
    // so both are recorded before step 3 lets anything refer to them: a
    // component and an instance's name go into the tables that expansion
    // reads. A type, a fact, a directive, or an `.extern fn` depends on
    // neither and is added here, which keeps the top-level types and facts
    // ahead of every instance's: types register in the order they are
    // added unless one names a later one, and the order facts load in is
    // the order their strings are interned in. A top-level `.decl` waits
    // for step 4.
    for item in items {
        match item {
            Item::Type(_)
            | Item::Fact(_)
            | Item::Input(_)
            | Item::Output(_)
            | Item::Printsize(_)
            | Item::ExternFn(_)
            | Item::ExternSemilattice(_) => assembler.add(item)?,
            Item::Comp(comp) => {
                components.insert(comp.name.clone(), comp);
            }
            Item::Init(init) => {
                instances.insert(init.instance.to_lowercase(), init.instance.clone());
                ordered.push(Item::Init(init));
            }
            Item::Decl(relation) => declarations.push(relation),
            Item::Rule(_) => ordered.push(item),
            Item::Override(_) => {
                return Err(grammar_bug(
                    "the grammar admits `.override` in a `.comp` body only",
                ));
            }
        }
    }

    // Step 3: add the rules in source order, replacing each `.init` with
    // the items its instance expands to. Keeping one order for both puts
    // an instance's rules where its `.init` is written.
    for item in ordered {
        if let Item::Init(init) = item {
            for item in inline::expand(init, &mut components, &instances)? {
                assembler.add(item)?;
            }
        } else {
            assembler.add(item)?;
        }
    }

    // Step 4: add the top-level relations, ahead of the instances'.
    assembler.add_top_level_declarations(declarations)?;

    // Step 5: check the program as a whole.
    assembler.finish()
}

/// Lowers every top-level item of a program, in source order.
fn lower(root: Node<'_>) -> Result<Vec<Item>, ParseError> {
    let mut items = Vec::new();
    for node in root.children() {
        match node.rule() {
            Rule::EOI => {}
            Rule::include_directive => {
                return Err(grammar_bug(
                    "includes must be resolved before program assembly",
                ));
            }
            _ => items.extend(Item::from_parsed_rule(node)?),
        }
    }
    Ok(items)
}

// =============================================================================
// Assembler
// =============================================================================

/// The program under construction. Takes items in with `add` and is
/// consumed by `finish`, which validates them as a whole.
#[derive(Debug, Default)]
struct Assembler {
    // Registered together in `finish`: a `.type` may name one added later.
    types: Vec<TypeDecl>,
    relations: Vec<Relation>,
    rules: Vec<FlowLogRule>,
    udfs: Vec<ExternFn>,
    semilattices: Vec<ExternSemilattice>,
    // Raw heads retain source spellings for undeclared-relation diagnostics.
    raw_facts: Vec<FlowLogRule>,
    input_directives: Vec<InputDirective>,
    output_directives: Vec<OutputDirective>,
    printsize_directives: Vec<PrintSizeDirective>,
}

impl Assembler {
    /// Adds one item whose names are final.
    ///
    /// No name is looked up yet: `finish` registers the types and resolves
    /// what names them, and applies the directives, so an item may name a
    /// type or a relation added after it.
    ///
    /// Errors if the item is an `.init`, a `.comp`, or an `.override`,
    /// which component expansion must have removed, an `.extern fn` of a
    /// built-in's name, or an `.extern` of a name another already
    /// declares: both name a function of the one Rust module.
    fn add(&mut self, item: Item) -> Result<(), ParseError> {
        match item {
            Item::Type(decl) => self.types.push(decl),
            Item::Decl(relation) => self.relations.push(relation),
            Item::Rule(rule) => self.rules.push(rule),
            Item::Fact(fact) => self.raw_facts.push(fact),
            Item::Input(directive) => self.input_directives.push(directive),
            Item::Output(directive) => self.output_directives.push(directive),
            Item::Printsize(directive) => self.printsize_directives.push(directive),
            Item::ExternFn(ext) => {
                if BuiltinOperator::from_keyword(ext.name()).is_some() {
                    return Err(ParseError::ReservedExternFnName {
                        span: ext.span(),
                        name: ext.name().to_string(),
                    });
                }
                self.check_extern_name(ext.name(), ext.span())?;
                self.udfs.push(ext);
            }
            Item::ExternSemilattice(ext) => {
                self.check_extern_name(ext.name(), ext.span())?;
                self.semilattices.push(ext);
            }
            Item::Init(_) | Item::Comp(_) | Item::Override(_) => {
                return Err(grammar_bug("a component-only item reached the program"));
            }
        }
        Ok(())
    }

    /// Errors if an `.extern` added so far declares `name`, which the one
    /// at `span` declares again.
    fn check_extern_name(&self, name: &str, span: Span) -> Result<(), ParseError> {
        let functions = self.udfs.iter().map(|udf| (udf.name(), udf.span()));
        let semilattices = self
            .semilattices
            .iter()
            .map(|semilattice| (semilattice.name(), semilattice.span()));
        let mut declared = functions.chain(semilattices);
        match declared.find(|(prior, _)| *prior == name) {
            Some((_, prior)) => Err(ParseError::DuplicateExternFn {
                span,
                prior,
                name: name.to_string(),
            }),
            None => Ok(()),
        }
    }

    /// Adds the top-level relations, ahead of every relation added so far.
    ///
    /// Errors if one says `overridable`, which only a component body
    /// admits.
    fn add_top_level_declarations(
        &mut self,
        declarations: Vec<Relation>,
    ) -> Result<(), ParseError> {
        for relation in &declarations {
            if let Some(span) = relation.overridable() {
                return Err(ParseError::OverridableOutsideComp {
                    span,
                    name: relation.raw_name().to_string(),
                });
            }
        }
        self.relations.splice(0..0, declarations);
        Ok(())
    }

    /// Normalizes and validates the expanded program before folding raw facts.
    fn finish(mut self) -> Result<Program, ParseError> {
        // Every type first, so that a declaration may name one wherever
        // it is declared.
        let mut type_registry = TypeRegistry::new();
        type_registry.register_all(&self.types)?;
        for relation in &mut self.relations {
            relation.resolve(&type_registry)?;
        }
        for udf in &mut self.udfs {
            udf.resolve(&type_registry)?;
        }
        for semilattice in &mut self.semilattices {
            semilattice.resolve(&type_registry)?;
        }

        resolve::check_declarations(&self.relations, &self.semilattices)?;
        resolve::apply_directives(
            &mut self.relations,
            self.input_directives,
            self.output_directives,
            self.printsize_directives,
        )?;
        if !self.relations.iter().any(Relation::is_output_printsize) {
            return Err(ParseError::NoOutput);
        }
        resolve::normalize_dots(&mut self.relations, &mut self.rules, &mut self.raw_facts);
        // Before substitution, which turns a cast over a tuple it takes
        // apart into a cast of the field it reads, and needs the cast's
        // resolved target to name that field's type.
        resolve::resolve_type_names(&mut self.rules, &mut self.raw_facts, &type_registry)?;
        substitute::substitute_assignments(&mut self.rules)?;
        resolve::check_references(&self.relations, &self.rules, &self.raw_facts)?;

        let mut facts = HashMap::new();
        for raw_fact in self.raw_facts {
            let (name, fact) = InlineFact::from_rule(&raw_fact)?;
            facts.entry(name).or_insert_with(Vec::new).push(fact);
        }
        Ok(Program {
            relations: self.relations,
            rules: self.rules,
            udfs: self.udfs,
            semilattices: self.semilattices,
            facts,
            type_registry,
            warnings: Vec::new(),
        })
    }
}

// =============================================================================
// Tests
// =============================================================================

#[cfg(test)]
mod tests {
    use flowlog_common::Span;
    use rstest::rstest;

    use super::*;
    use crate::DataType;
    use crate::assert_err;
    use crate::error::DirectiveKind;

    #[test]
    fn rejects_duplicate_decl() {
        // `Edge` collides with `edge`: declaration names are case-insensitive.
        assert_err!(
            assemble(
                ".decl edge(x: number)\n.decl Edge(y: number)\n",
                FileId::new(0),
            ),
            ParseError::DuplicateDecl { .. }
        );
    }

    /// Nothing a program derives can be observed without an `.output` or
    /// `.printsize`, so assembly rejects it before any later stage runs.
    #[test]
    fn rejects_a_program_without_an_output_or_printsize() {
        assert_err!(
            assemble(
                ".decl E(x: number)\n.input E\n.decl R(x: number)\nR(x) :- E(x).\n",
                FileId::new(0),
            ),
            ParseError::NoOutput
        );
    }

    #[test]
    fn a_printsize_alone_is_an_output() {
        assemble(
            ".decl E(x: number)\n.input E\n.decl R(x: number)\n.printsize R\nR(x) :- E(x).\n",
            FileId::new(0),
        )
        .unwrap();
    }

    #[test]
    fn a_top_level_overridable_decl_is_rejected() {
        assert_err!(
            assemble(".decl Foo(x: number) overridable\n.output Foo", FileId::new(0)),
            ParseError::OverridableOutsideComp { name, .. } if name == "Foo"
        );
    }

    /// An instance's names are qualified before any of its types is looked
    /// up, so a reference that does not resolve is reported ahead of an
    /// unknown attribute type, whichever is written first.
    #[rstest]
    #[case::reference_first("R(x) :- cfg.X(x). .decl S(x: Missing)")]
    #[case::type_first(".decl S(x: Missing) R(x) :- cfg.X(x).")]
    fn an_unresolved_reference_is_reported_before_an_unknown_type(#[case] body: &str) {
        let src = format!(".comp Holder {{ .decl R(x: symbol) {body} }}\n.init h = Holder");
        assert_err!(
            assemble(&src, FileId::new(0)),
            ParseError::UnresolvedQualifiedRef { .. }
        );
    }

    #[test]
    fn a_component_decl_with_an_unknown_type_is_reported_at_the_type() {
        let source = ".comp C { .decl R(x: Missing) }\n.init c = C";
        let Err(ParseError::UnknownAttributeType { span, name }) = assemble(source, FileId::new(0))
        else {
            panic!("no type is declared as `Missing`");
        };
        assert_eq!(name, "Missing");
        // Byte offsets of `Missing` in the body.
        assert_eq!((span.start(), span.end()), (21, 28));
    }

    #[test]
    fn rejects_duplicate_extern_fn() {
        assert_err!(
            assemble(
                ".extern fn hash(x: int64) -> int64\n.extern fn hash(y: int64) -> int64\n",
                FileId::new(0),
            ),
            ParseError::DuplicateExternFn { .. }
        );
    }

    /// An `.extern fn` and an `.extern semilattice` name functions of the
    /// one Rust module, so no two of either kind share a name.
    #[rstest]
    #[case(".extern fn gcd(x: int64) -> int64\n.extern semilattice gcd<int64>\n")]
    #[case(".extern semilattice gcd<int64>\n.extern fn gcd(x: int64) -> int64\n")]
    #[case(".extern semilattice gcd<int64>\n.extern semilattice gcd<int32>\n")]
    fn rejects_duplicate_extern_semilattice(#[case] source: &str) {
        assert_err!(
            assemble(source, FileId::new(0)),
            ParseError::DuplicateExternFn { name, .. } if name == "gcd"
        );
    }

    #[test]
    fn rejects_a_semilattice_over_an_unknown_type() {
        assert_err!(
            assemble(
                ".extern semilattice join<Val>\n.decl R(x: int32)\n.output R\n",
                FileId::new(0),
            ),
            ParseError::UnknownSemilatticeType { semilattice, name, .. }
                if semilattice == "join" && name == "Val"
        );
    }

    #[test]
    fn an_extern_fn_may_name_a_type_declared_after_it() {
        let program = assemble(
            ".extern fn clip(r: Range) -> Range\n.type Range = (lo: int32, hi: int32)\n\
             .decl A(x: int32)\n.output A\n",
            FileId::new(0),
        )
        .expect("`Range` is declared");
        let range = DataType::FixedTuple(vec![DataType::Int32, DataType::Int32]);
        assert_eq!(program.udfs()[0].ret_type(), range);
    }

    /// Every call by a built-in's name reaches the built-in, so an
    /// `.extern fn` of that name could never run. Walks the built-ins, so
    /// one added later is refused too.
    #[test]
    fn rejects_extern_fn_named_after_any_built_in() {
        for op in BuiltinOperator::ALL {
            let builtin = op.keyword();
            let source = format!(".extern fn {builtin}(s: string) -> int32\n");
            assert_err!(
                assemble(&source, FileId::new(0)),
                ParseError::ReservedExternFnName { name, .. } if name == builtin
            );
        }
    }

    #[test]
    fn accepts_extern_fn_named_like_no_built_in() {
        assemble(
            ".extern fn byte_len(s: string) -> int32\n.decl A(x: int32)\n.output A\n",
            FileId::new(0),
        )
        .expect("`byte_len` is free");
    }

    #[rstest]
    fn top_level_decl_resolves_component_subtype(#[values(true, false)] declaration_first: bool) {
        let declaration = ".decl Out(x: c.Context)\n.output Out";
        let component = ".comp C { .type Context <: symbol }\n.init c = C";
        let source = if declaration_first {
            format!("{declaration}\n{component}")
        } else {
            format!("{component}\n{declaration}")
        };
        let program = assemble(&source, FileId::new(0)).unwrap();
        let attribute = &program.relations()[0].attributes()[0];
        assert_eq!(attribute.data_type(), &crate::DataType::String);
        assert_eq!(
            Some(attribute.type_id()),
            program.type_registry.lookup("c.Context")
        );
        assert_ne!(
            Some(attribute.type_id()),
            program.type_registry.lookup("symbol")
        );
    }

    /// Facts load in this order, and with it their strings are interned,
    /// so a top-level fact written after an `.init` still comes first.
    #[test]
    fn top_level_facts_precede_the_facts_of_an_instance() {
        let program = assemble(
            ".decl R(x: number)\n.output R\n\
             .comp C { R(1). }\n.init c = C\n\
             R(2).",
            FileId::new(0),
        )
        .unwrap();
        let values: Vec<String> = program.facts()["r"]
            .iter()
            .map(|fact| fact.columns[0].to_string())
            .collect();
        assert_eq!(values, ["2", "1"]);
    }

    /// Strings are interned as facts load, so a fact of a variant with
    /// fields loads where it is written, not after the others.
    #[test]
    fn a_fact_of_a_variant_keeps_its_place_among_other_facts() {
        let program = assemble(
            ".type List = Nil {} | Cons { head: number, tail: List }\n\
             .decl R(s: symbol, l: List)\n.output R\n\
             R(\"a\", $Nil()).\nR(\"b\", $Cons(1, $Nil())).\nR(\"c\", $Nil()).",
            FileId::new(0),
        )
        .unwrap();
        let strings: Vec<String> = program.facts()["r"]
            .iter()
            .map(|fact| fact.columns[0].to_string())
            .collect();
        assert_eq!(strings, ["\"a\"", "\"b\"", "\"c\""]);
    }

    #[test]
    fn top_level_declarations_keep_their_order_before_component_declarations() {
        let program = assemble(
            ".decl Before(x: number)\n.output Before\n\
             .comp C { .decl Inner(x: number) }\n.init c = C\n\
             .decl After(x: number)",
            FileId::new(0),
        )
        .unwrap();
        let names: Vec<_> = program.relations().iter().map(Relation::name).collect();
        assert_eq!(names, ["before", "after", "c\u{b7}inner"]);
    }

    #[test]
    fn rejects_duplicate_component_decl() {
        assert_err!(
            assemble(
                ".comp C { .decl R(x: number) }\n.init c = C\n.init c = C",
                FileId::new(0),
            ),
            ParseError::DuplicateDecl { .. }
        );
    }

    #[test]
    fn duplicate_outputs_from_sibling_components_are_rejected() {
        assert_err!(
            assemble(
                ".comp Source { .decl R(x: number) }\n\
                 .comp Writer { .output source.R }\n\
                 .init source = Source\n\
                 .init a = Writer\n\
                 .init b = Writer",
                FileId::new(0),
            ),
            ParseError::DuplicateDirective { .. }
        );
    }

    /// A component's directives are checked with the top-level ones, so a
    /// relation named twice is rejected wherever the two directives sit.
    #[rstest]
    #[case::in_one_body(".comp C { .decl R(x: number) .output R .output R }\n.init c = C")]
    #[case::in_a_parent_and_its_child(
        ".comp Base { .decl R(x: number) .output R }\n\
         .comp Sub : Base { .output R }\n\
         .init c = Sub"
    )]
    #[case::in_a_body_and_at_top_level(
        ".comp C { .decl R(x: number) .output R }\n.init c = C\n.output c.R"
    )]
    fn a_component_relation_output_twice_is_rejected(#[case] source: &str) {
        assert_err!(
            assemble(source, FileId::new(0)),
            ParseError::DuplicateDirective {
                kind: DirectiveKind::Output,
                ..
            }
        );
    }

    /// The later directive in the source is the duplicate, though the
    /// top-level one is collected before the instance expands.
    #[test]
    fn a_duplicate_directive_is_reported_against_the_earlier_one_in_the_source() {
        let source = ".comp C { .decl R(x: number) .output R }\n.init c = C\n.output c.R";
        let Err(ParseError::DuplicateDirective { span, prior, .. }) =
            assemble(source, FileId::new(0))
        else {
            panic!("the two `.output` directives name one relation");
        };
        // Byte offsets of `R` in the body and of `c.R` at top level.
        assert_eq!((prior.start(), span.start()), (37, 61));
    }

    /// Each kind of directive in a component body lands on the relation its
    /// instance declares, and on nothing else of that relation.
    // Cases: directive, (has_input, has_output, printsize).
    #[rstest]
    #[case(".input R", (true, false, false))]
    #[case(".output R", (false, true, false))]
    #[case(".printsize R", (false, false, true))]
    fn a_component_directive_applies_to_its_instance_relation(
        #[case] directive: &str,
        #[case] expected: (bool, bool, bool),
    ) {
        let source = format!(
            ".comp C {{ .decl R(x: number) {directive} }}\n.init c = C\n\
             .decl Out(x: number)\n.output Out"
        );
        let program = assemble(&source, FileId::new(0)).unwrap();
        let relation = program
            .relations()
            .iter()
            .find(|rel| rel.name() == "c\u{b7}r")
            .expect("declared by the instance");
        assert_eq!(
            (
                relation.has_input(),
                relation.has_output(),
                relation.printsize()
            ),
            expected
        );
    }

    #[test]
    fn a_component_input_on_a_tuple_column_is_rejected() {
        assert_err!(
            assemble(
                ".type Pair = (a: symbol, b: symbol)\n\
                 .comp C { .decl In(p: Pair) .input In }\n\
                 .init c = C",
                FileId::new(0),
            ),
            ParseError::TupleInInput { .. }
        );
    }

    #[test]
    fn init_rules_keep_source_order() {
        let program = assemble(
            "
            .decl a(x: number)
            .decl b(x: number)
            .output b
            .comp C {
              .decl s(x: number)
              .decl t(x: number)
              t(X) :- s(X).
            }
            .comp Empty { }
            a(X) :- b(X).
            .init c = C
            .init empty = Empty
            b(X) :- a(X).
            .init d = C
            ",
            FileId::new(0),
        )
        .unwrap();
        let heads: Vec<&str> = program.rules().iter().map(|r| r.head().name()).collect();
        assert_eq!(heads, ["a", "c\u{b7}t", "b", "d\u{b7}t"]);
    }

    /// A type may be named wherever it is declared: at the top level or in
    /// an instance, before or after the item that names it, by a `.type`
    /// as by a `.decl`. `R`'s column lowers to the primitive the type it
    /// names reaches.
    // Cases: source, the primitive of `R`'s column.
    #[rstest]
    #[case::a_top_level_type_names_a_later_one(
        ".type B <: A\n.type A <: number\n.decl R(x: B)\n.output R",
        DataType::Int32
    )]
    #[case::a_top_level_type_names_an_instance_type(
        ".comp C { .type Town <: symbol }\n.init cfg = C\n\
         .type Place = cfg.Town\n.decl R(x: Place)\n.output R",
        DataType::String
    )]
    #[case::an_instance_type_names_an_earlier_instance_type(
        ".comp B { .type Y <: symbol }\n\
         .comp A { .type X = b.Y  .decl R(x: X) .output R }\n.init b = B\n.init a = A",
        DataType::String
    )]
    #[case::an_instance_type_names_a_later_instance_type(
        ".comp B { .type Y <: symbol }\n\
         .comp A { .type X = b.Y  .decl R(x: X) .output R }\n.init a = A\n.init b = B",
        DataType::String
    )]
    #[case::an_instance_decl_names_a_later_instance_type(
        ".comp B { .type Y <: symbol }\n\
         .comp A { .decl R(x: b.Y) .output R }\n.init a = A\n.init b = B",
        DataType::String
    )]
    #[case::a_component_type_names_a_later_one(
        ".comp C { .type B <: A  .type A <: number  .decl R(x: B) .output R }\n.init c = C",
        DataType::Int32
    )]
    #[case::an_instance_decl_names_a_later_top_level_type(
        ".comp C { .decl R(x: City) .output R }\n.init c = C\n.type City <: symbol",
        DataType::String
    )]
    #[case::an_instance_type_names_a_later_top_level_type(
        ".comp C { .type Capital <: City  .decl R(x: Capital) .output R }\n\
         .init c = C\n.type City <: symbol",
        DataType::String
    )]
    #[case::a_top_level_decl_names_an_instance_type(
        ".decl R(x: c.Town)\n.output R\n.comp C { .type Town <: symbol }\n.init c = C",
        DataType::String
    )]
    fn a_type_is_named_wherever_it_is_declared(#[case] source: &str, #[case] expected: DataType) {
        let program = assemble(source, FileId::new(0)).unwrap();
        let relation = program
            .relations()
            .iter()
            .find(|r| r.raw_name().ends_with('R'));
        let relation = relation.expect("`R` is declared");
        assert_eq!(relation.data_type(), [expected]);
    }

    /// A cycle may run through an instance: the top-level `Top` and the
    /// instance's `c.T` each name the other.
    #[test]
    fn types_in_a_cycle_through_an_instance_are_rejected() {
        let source = ".comp C { .type T <: Top  .decl R(x: T) .output R }\n\
                      .init c = C\n.type Top <: c.T";
        // `.type T <: Top`, the declaration the cycle passes through.
        let in_component = Span::new(FileId::new(0), 10, 24);
        assert_err!(
            assemble(source, FileId::new(0)),
            ParseError::CircularTypeDecl { name, others, .. }
                if name == "Top" && *others == [(in_component, "c.T".to_string())]
        );
    }

    /// Two instances of one component declare their types at one span, so
    /// a cycle between them names each by its instance.
    #[test]
    fn types_in_a_cycle_between_two_instances_are_named_by_instance() {
        let source = ".comp C<T> { .type X = T }
.init a = C<b.X>
.init b = C<a.X>";
        // `.type X = T`, declared once and instantiated as `a.X` and `b.X`.
        let in_component = Span::new(FileId::new(0), 13, 24);
        assert_err!(
            assemble(source, FileId::new(0)),
            ParseError::CircularTypeDecl { span, name, others }
                if *span == in_component
                    && name == "a.X"
                    && *others == [(in_component, "b.X".to_string())]
        );
    }
}
