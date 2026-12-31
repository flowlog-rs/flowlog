# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.6.0](https://github.com/flowlog-rs/flowlog/compare/flowlog-parser-v0.5.1...flowlog-parser-v0.6.0) - 2026-12-31

### Added

- [**breaking**] read a variant with fields from an input ([#776](https://github.com/flowlog-rs/flowlog/pull/776))
- [**breaking**] let a fact hold a variant with fields ([#775](https://github.com/flowlog-rs/flowlog/pull/775))
- *(parser)* let a cycle of algebraic data types pass through an alias ([#774](https://github.com/flowlog-rs/flowlog/pull/774))
- [**breaking**] support recursive algebraic data types ([#772](https://github.com/flowlog-rs/flowlog/pull/772))
- [**breaking**] return compile warnings as values, and show them in cargo build ([#768](https://github.com/flowlog-rs/flowlog/pull/768))
- [**breaking**] add the lower, upper, trim, and index_of built-ins ([#731](https://github.com/flowlog-rs/flowlog/pull/731))
- [**breaking**] keep a name of sibling aggregates apart ([#753](https://github.com/flowlog-rs/flowlog/pull/753))
- [**breaking**] let a pattern in an aggregate's braces hold a `_` ([#752](https://github.com/flowlog-rs/flowlog/pull/752))
- [**breaking**] match algebraic data types against variant patterns ([#716](https://github.com/flowlog-rs/flowlog/pull/716))
- [**breaking**] build algebraic data types whose variants have fields ([#715](https://github.com/flowlog-rs/flowlog/pull/715))
- *(planner)* always plan with optimized layouts ([#745](https://github.com/flowlog-rs/flowlog/pull/745))
- read algebraic data types with fieldless variants from inputs ([#708](https://github.com/flowlog-rs/flowlog/pull/708))
- compile algebraic data types with fieldless variants ([#705](https://github.com/flowlog-rs/flowlog/pull/705))
- *(parser)* accept algebraic data types with fieldless variants ([#704](https://github.com/flowlog-rs/flowlog/pull/704))
- *(parser)* accept union types, `.type U = A | B` ([#691](https://github.com/flowlog-rs/flowlog/pull/691))

### Fixed

- *(parser)* show a diagnostic in the file its text was written in ([#770](https://github.com/flowlog-rs/flowlog/pull/770))
- *(parser)* [**breaking**] refuse an extern function named after a built-in ([#730](https://github.com/flowlog-rs/flowlog/pull/730))
- *(parser)* [**breaking**] refuse a variable that only a cast reads ([#755](https://github.com/flowlog-rs/flowlog/pull/755))
- *(parser)* [**breaking**] type-check an assignment that nothing reads ([#742](https://github.com/flowlog-rs/flowlog/pull/742))
- *(parser)* [**breaking**] settle aggregate widths over the whole rule ([#746](https://github.com/flowlog-rs/flowlog/pull/746))
- *(parser)* resolve a type name wherever the type is declared ([#693](https://github.com/flowlog-rs/flowlog/pull/693))
- *(parser)* refuse component instances nested past a limit ([#683](https://github.com/flowlog-rs/flowlog/pull/683))
- *(parser)* bind a supertype's argument in an inherited tuple `.type` ([#679](https://github.com/flowlog-rs/flowlog/pull/679))
- *(parser)* [**breaking**] check a component's directives with the top-level ones ([#669](https://github.com/flowlog-rs/flowlog/pull/669))

### Other

- *(parser)* [**breaking**] name an algebraic data type in DataType, and keep the declarations by name ([#771](https://github.com/flowlog-rs/flowlog/pull/771))
- *(parser)* split cast lowering from the subtype pass and name both passes alike ([#690](https://github.com/flowlog-rs/flowlog/pull/690))
- name module entries foo.rs, not foo/mod.rs ([#686](https://github.com/flowlog-rs/flowlog/pull/686))
- *(parser)* build a program from one list of items ([#681](https://github.com/flowlog-rs/flowlog/pull/681))
- fix stale references and check private rustdoc links in CI ([#660](https://github.com/flowlog-rs/flowlog/pull/660))
- *(parser)* [**breaking**] lower a component's `.decl` with the top-level one ([#678](https://github.com/flowlog-rs/flowlog/pull/678))
- *(codegen)* [**breaking**] compute an incremental engine's static part once, at `()` ([#658](https://github.com/flowlog-rs/flowlog/pull/658))
- list every crate and how the runtime is depended on ([#601](https://github.com/flowlog-rs/flowlog/pull/601))
- *(parser)* [**breaking**] keep each lattice's facts in one table ([#628](https://github.com/flowlog-rs/flowlog/pull/628))
- replace per-type macros with generics ([#631](https://github.com/flowlog-rs/flowlog/pull/631))

## [0.5.1](https://github.com/flowlog-rs/flowlog/compare/flowlog-parser-v0.5.0...flowlog-parser-v0.5.1) - 2026-11-23

### Added

- support rows wider than 12 columns ([#635](https://github.com/flowlog-rs/flowlog/pull/635))
- let ord number a tuple ([#634](https://github.com/flowlog-rs/flowlog/pull/634))

### Other

- fix drift between CI, tooling, and the code ([#633](https://github.com/flowlog-rs/flowlog/pull/633))
- drop unused dependencies and check for them in CI ([#632](https://github.com/flowlog-rs/flowlog/pull/632))

## [0.5.0](https://github.com/flowlog-rs/flowlog/compare/flowlog-parser-v0.4.0...flowlog-parser-v0.5.0) - 2026-11-21

### Added

- choice domains keep one row per key of a relation ([#592](https://github.com/flowlog-rs/flowlog/pull/592))
- *(sqlite)* read and write interned strings as dictionary ids ([#503](https://github.com/flowlog-rs/flowlog/pull/503))

### Fixed

- [**breaking**] let an atom read a variable assigned a computed value ([#541](https://github.com/flowlog-rs/flowlog/pull/541))
- *(planner)* plan a body without rows against a one-row unit ([#539](https://github.com/flowlog-rs/flowlog/pull/539))
- *(parser)* reject a rule body with no positive atom or aggregate ([#516](https://github.com/flowlog-rs/flowlog/pull/516))
- build a program with no input, or with every output pruned ([#484](https://github.com/flowlog-rs/flowlog/pull/484))
- define integer arithmetic in the runtime, allow type-limit comparisons ([#483](https://github.com/flowlog-rs/flowlog/pull/483))
- *(runtime)* keep `1 ^ e` and `-1 ^ e` exact for a negative exponent ([#480](https://github.com/flowlog-rs/flowlog/pull/480))
- *(parser)* pin literals inside `match` and `contains` operands ([#477](https://github.com/flowlog-rs/flowlog/pull/477))
- *(parser)* check every `as()` operand against its target's root ([#492](https://github.com/flowlog-rs/flowlog/pull/492))
- give a literal in `as()` its target's width ([#487](https://github.com/flowlog-rs/flowlog/pull/487))
- *(parser)* reject body atoms whose arity disagrees with their .decl ([#452](https://github.com/flowlog-rs/flowlog/pull/452))

### Other

- *(parser)* [**breaking**] make `_` in a tuple an anonymous variable ([#458](https://github.com/flowlog-rs/flowlog/pull/458))
- *(parser)* [**breaking**] give rule variables a type instead of a String ([#456](https://github.com/flowlog-rs/flowlog/pull/456))
- dual-license under MIT OR Apache-2.0 ([#451](https://github.com/flowlog-rs/flowlog/pull/451))

## [0.4.0](https://github.com/flowlog-rs/flowlog/compare/flowlog-parser-v0.3.0...flowlog-parser-v0.4.0) - 2026-10-19

### Added

- *(parser)* [**breaking**] parse a program from a string, and rename parse to parse_file ([#436](https://github.com/flowlog-rs/flowlog/pull/436))
- [**breaking**] aggregate expressions and lattice relations ([#431](https://github.com/flowlog-rs/flowlog/pull/431))
- aggregate per rule, so a relation unions its rules' answers ([#427](https://github.com/flowlog-rs/flowlog/pull/427))
- append relations accept inserts across epochs and never delete ([#407](https://github.com/flowlog-rs/flowlog/pull/407))
- [**breaking**] give every collection the weight of its own mutability ([#393](https://github.com/flowlog-rs/flowlog/pull/393))
- define relation mutability and infer it per stratum ([#385](https://github.com/flowlog-rs/flowlog/pull/385))
- *(parser)* let a component inherit from several parents ([#383](https://github.com/flowlog-rs/flowlog/pull/383))
- bitwise operators and power in arithmetic expressions ([#381](https://github.com/flowlog-rs/flowlog/pull/381))
- *(parser)* hexadecimal literals and native-only `.plan` ([#379](https://github.com/flowlog-rs/flowlog/pull/379))

### Fixed

- *(parser)* read a factor's and an aggregate item's prefix once ([#438](https://github.com/flowlog-rs/flowlog/pull/438))

### Other

- *(codegen)* merge a lattice relation's union without a dedup ([#433](https://github.com/flowlog-rs/flowlog/pull/433))
- generate lint-clean code and allow only user-caused lints ([#402](https://github.com/flowlog-rs/flowlog/pull/402))
- *(codegen)* one fragment struct per side, and strata that compose their own head steps ([#401](https://github.com/flowlog-rs/flowlog/pull/401))
- codegen cleanups deferred from the mutability sweep ([#396](https://github.com/flowlog-rs/flowlog/pull/396))

## [0.3.0](https://github.com/flowlog-rs/flowlog/compare/flowlog-parser-v0.2.0...flowlog-parser-v0.3.0) - 2026-09-23

### Added

- *(planner)* describe every collection by a canonical form ([#373](https://github.com/flowlog-rs/flowlog/pull/373))

### Fixed

- *(parser)* accept question mark prefixes in declarations ([#363](https://github.com/flowlog-rs/flowlog/pull/363))
- *(parser)* [**breaking**] avoid recursive backtracking in nested syntax ([#361](https://github.com/flowlog-rs/flowlog/pull/361))
- *(parser)* resolve top-level component-qualified types ([#359](https://github.com/flowlog-rs/flowlog/pull/359))

## [0.2.0](https://github.com/flowlog-rs/flowlog/compare/flowlog-parser-v0.1.0...flowlog-parser-v0.2.0) - 2026-09-14

### Added

- *(parser)* honor arithmetic operator precedence ([#333](https://github.com/flowlog-rs/flowlog/pull/333))
- *(parser)* support question-mark-prefixed variables ([#329](https://github.com/flowlog-rs/flowlog/pull/329))
- *(compiler)* [**breaking**] report `.printsize` on stdout, route `-D -` to stdout, split output by sink ([#309](https://github.com/flowlog-rs/flowlog/pull/309))
- *(runtime)* own group-by aggregation ([#284](https://github.com/flowlog-rs/flowlog/pull/284))

### Fixed

- *(parser)* refuse `as` as a call name so a failed cast is not re-parsed ([#300](https://github.com/flowlog-rs/flowlog/pull/300))
- *(parser)* parse parenthesised factors without exponential backtracking ([#294](https://github.com/flowlog-rs/flowlog/pull/294))

### Other

- *(parser)* [**breaking**] resolve io directive parameters into typed sources ([#308](https://github.com/flowlog-rs/flowlog/pull/308))
- [**breaking**] drop extended execution modes and loop blocks ([#286](https://github.com/flowlog-rs/flowlog/pull/286))
- *(build)* [**breaking**] extract planner into flowlog-planner crate ([#273](https://github.com/flowlog-rs/flowlog/pull/273))

### Changed

- Arithmetic now evaluates `*`, `/`, and `%` before `+` and `-`, matching
  Souffle. Operators at the same precedence remain left-associative, and
  parentheses override precedence. This changes previously unparenthesized
  mixed expressions: `1 + 2 * 3` now yields `7`; use `(1 + 2) * 3` to retain `9`.

## [0.1.0](https://github.com/flowlog-rs/flowlog/releases/tag/flowlog-parser-v0.1.0) - 2026-07-26

### Added

- *(profiler)* record plan graph in codegen and read metrics back in… ([#242](https://github.com/flowlog-rs/flowlog/pull/242))

### Other

- *(release)* prep first crates.io publish; flowlog-compiler 0.5.0 ([#268](https://github.com/flowlog-rs/flowlog/pull/268))
- fold flowlog-typechecker into flowlog-parser ([#224](https://github.com/flowlog-rs/flowlog/pull/224))
- *(typechecker)* post-typecheck constant folding pass ([#209](https://github.com/flowlog-rs/flowlog/pull/209))
- extract `flowlog-typechecker` crate; per-site spelling in type errors ([#202](https://github.com/flowlog-rs/flowlog/pull/202))
- factor out `flowlog-common` and `flowlog-parser` ([#196](https://github.com/flowlog-rs/flowlog/pull/196))
