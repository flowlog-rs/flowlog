# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.5.0](https://github.com/flowlog-rs/flowlog/compare/flowlog-planner-v0.4.1...flowlog-planner-v0.5.0) - 2026-12-31

### Added

- [**breaking**] return compile warnings as values, and show them in cargo build ([#768](https://github.com/flowlog-rs/flowlog/pull/768))
- [**breaking**] keep a name of sibling aggregates apart ([#753](https://github.com/flowlog-rs/flowlog/pull/753))
- [**breaking**] let a pattern in an aggregate's braces hold a `_` ([#752](https://github.com/flowlog-rs/flowlog/pull/752))
- [**breaking**] match algebraic data types against variant patterns ([#716](https://github.com/flowlog-rs/flowlog/pull/716))
- [**breaking**] build algebraic data types whose variants have fields ([#715](https://github.com/flowlog-rs/flowlog/pull/715))
- *(planner)* always plan with optimized layouts ([#745](https://github.com/flowlog-rs/flowlog/pull/745))
- *(planner)* enable native physical layout optimization ([#702](https://github.com/flowlog-rs/flowlog/pull/702))
- *(planner)* add bounded randomized layout search ([#701](https://github.com/flowlog-rs/flowlog/pull/701))
- *(planner)* add local layout alignment operations ([#700](https://github.com/flowlog-rs/flowlog/pull/700))
- *(planner)* model native layout conversion costs ([#699](https://github.com/flowlog-rs/flowlog/pull/699))
- *(planner)* apply layout assignments across stratum plans ([#698](https://github.com/flowlog-rs/flowlog/pull/698))
- *(planner)* rewrite binding collapse layouts and adapt direct seeds ([#697](https://github.com/flowlog-rs/flowlog/pull/697))
- *(planner)* rewrite transformation layouts with expressions and metadata ([#696](https://github.com/flowlog-rs/flowlog/pull/696))
- [**breaking**] let an input hold its rows in another column order ([#656](https://github.com/flowlog-rs/flowlog/pull/656))

### Fixed

- *(parser)* [**breaking**] refuse a variable that only a cast reads ([#755](https://github.com/flowlog-rs/flowlog/pull/755))
- *(planner)* [**breaking**] limit where a lattice value may go inside its recursion ([#688](https://github.com/flowlog-rs/flowlog/pull/688))
- *(planner)* name each planned step by what it computes ([#624](https://github.com/flowlog-rs/flowlog/pull/624))

### Other

- *(parser)* [**breaking**] name an algebraic data type in DataType, and keep the declarations by name ([#771](https://github.com/flowlog-rs/flowlog/pull/771))
- *(codegen)* look up the range a join on no key is filtered to ([#719](https://github.com/flowlog-rs/flowlog/pull/719))
- *(codegen)* prepare types from physical binding layouts ([#694](https://github.com/flowlog-rs/flowlog/pull/694))
- *(codegen)* [**breaking**] look a loop variable's keying up in static arrangements ([#687](https://github.com/flowlog-rs/flowlog/pull/687))
- *(codegen)* [**breaking**] give each loop's time a type that knows its order ([#659](https://github.com/flowlog-rs/flowlog/pull/659))
- name module entries foo.rs, not foo/mod.rs ([#686](https://github.com/flowlog-rs/flowlog/pull/686))
- *(codegen)* [**breaking**] compute an incremental engine's static part once, at `()` ([#658](https://github.com/flowlog-rs/flowlog/pull/658))
- *(planner)* [**breaking**] carry a step's operation as a field ([#654](https://github.com/flowlog-rs/flowlog/pull/654))
- list every crate and how the runtime is depended on ([#601](https://github.com/flowlog-rs/flowlog/pull/601))

## [0.4.1](https://github.com/flowlog-rs/flowlog/compare/flowlog-planner-v0.4.0...flowlog-planner-v0.4.1) - 2026-11-23

### Added

- support rows wider than 12 columns ([#635](https://github.com/flowlog-rs/flowlog/pull/635))

## [0.4.0](https://github.com/flowlog-rs/flowlog/compare/flowlog-planner-v0.3.0...flowlog-planner-v0.4.0) - 2026-11-21

### Added

- choice domains keep one row per key of a relation ([#592](https://github.com/flowlog-rs/flowlog/pull/592))
- *(planner)* [**breaking**] map a relation binding's collapsed rows to its output by a flow ([#623](https://github.com/flowlog-rs/flowlog/pull/623))
- [**breaking**] let a relation hold its output rows in another column order ([#620](https://github.com/flowlog-rs/flowlog/pull/620))
- *(planner)* carry physical field orders in relation bindings ([#524](https://github.com/flowlog-rs/flowlog/pull/524))
- *(planner)* order joins along a join tree and avoid cross products ([#448](https://github.com/flowlog-rs/flowlog/pull/448))

### Fixed

- *(planner)* value a lattice relation's input through its merge ([#590](https://github.com/flowlog-rs/flowlog/pull/590))
- *(planner)* record each rule's plan tree after sharing ([#548](https://github.com/flowlog-rs/flowlog/pull/548))
- [**breaking**] let an atom read a variable assigned a computed value ([#541](https://github.com/flowlog-rs/flowlog/pull/541))
- *(planner)* test a negated atom against the aggregate value it reads ([#540](https://github.com/flowlog-rs/flowlog/pull/540))
- *(planner)* plan a body without rows against a one-row unit ([#539](https://github.com/flowlog-rs/flowlog/pull/539))
- *(planner)* emit a stratum's relations and entered collections in a fixed order ([#510](https://github.com/flowlog-rs/flowlog/pull/510))
- *(planner)* hold a collection only maps read as rows ([#488](https://github.com/flowlog-rs/flowlog/pull/488))
- *(planner)* keep a shared collection keyed while an aggregate reads it ([#479](https://github.com/flowlog-rs/flowlog/pull/479))

### Other

- *(planner)* serve an equal-form member with an identity map ([#622](https://github.com/flowlog-rs/flowlog/pull/622))
- build each relation binding complete and drop its field order ([#619](https://github.com/flowlog-rs/flowlog/pull/619))
- *(planner)* generate logical dedup/aggregation on head in planning phase ([#502](https://github.com/flowlog-rs/flowlog/pull/502))
- *(parser)* [**breaking**] make `_` in a tuple an anonymous variable ([#458](https://github.com/flowlog-rs/flowlog/pull/458))
- *(parser)* [**breaking**] give rule variables a type instead of a String ([#456](https://github.com/flowlog-rs/flowlog/pull/456))

## [0.3.0](https://github.com/flowlog-rs/flowlog/compare/flowlog-planner-v0.2.0...flowlog-planner-v0.3.0) - 2026-10-19

### Added

- [**breaking**] aggregate expressions and lattice relations ([#431](https://github.com/flowlog-rs/flowlog/pull/431))
- aggregate per rule, so a relation unions its rules' answers ([#427](https://github.com/flowlog-rs/flowlog/pull/427))
- append relations accept inserts across epochs and never delete ([#407](https://github.com/flowlog-rs/flowlog/pull/407))
- [**breaking**] give every collection the weight of its own mutability ([#393](https://github.com/flowlog-rs/flowlog/pull/393))
- *(planner)* give every planned collection a mutability ([#387](https://github.com/flowlog-rs/flowlog/pull/387))
- define relation mutability and infer it per stratum ([#385](https://github.com/flowlog-rs/flowlog/pull/385))

### Fixed

- *(planner)* number a pushdown copy's filter apart from its target ([#437](https://github.com/flowlog-rs/flowlog/pull/437))
- *(planner)* keep the copying step of a rule that reads one relation as it is ([#428](https://github.com/flowlog-rs/flowlog/pull/428))
- *(planner)* hold a keyed collection no join reads as rows ([#415](https://github.com/flowlog-rs/flowlog/pull/415))
- *(planner)* land a pushdown copy at the top of its target's map chain ([#413](https://github.com/flowlog-rs/flowlog/pull/413))

### Other

- *(codegen)* one fragment struct per side, and strata that compose their own head steps ([#401](https://github.com/flowlog-rs/flowlog/pull/401))
- split codegen into its own flowlog-codegen crate ([#398](https://github.com/flowlog-rs/flowlog/pull/398))

## [0.2.0](https://github.com/flowlog-rs/flowlog/compare/flowlog-planner-v0.1.0...flowlog-planner-v0.2.0) - 2026-09-23

### Added

- *(planner)* share collections across rules by canonical form ([#374](https://github.com/flowlog-rs/flowlog/pull/374))
- *(planner)* describe every collection by a canonical form ([#373](https://github.com/flowlog-rs/flowlog/pull/373))

### Fixed

- *(planner)* merge atoms with equal variable sets before propagation ([#362](https://github.com/flowlog-rs/flowlog/pull/362))
- *(parser)* [**breaking**] avoid recursive backtracking in nested syntax ([#361](https://github.com/flowlog-rs/flowlog/pull/361))

### Other

- *(planner)* share the preludes of earlier strata by canonical form ([#377](https://github.com/flowlog-rs/flowlog/pull/377))
- *(planner)* keep one fingerprint per collection and let the form share ([#376](https://github.com/flowlog-rs/flowlog/pull/376))
- *(planner)* fold semijoins once and push original filters down the plan ([#368](https://github.com/flowlog-rs/flowlog/pull/368))
- [**breaking**] goodbye SIP ([#365](https://github.com/flowlog-rs/flowlog/pull/365))

## [0.1.0](https://github.com/flowlog-rs/flowlog/releases/tag/flowlog-planner-v0.1.0) - 2026-09-14

### Other

- [**breaking**] drop extended execution modes and loop blocks ([#286](https://github.com/flowlog-rs/flowlog/pull/286))
- *(planner)* harden catalog metadata ([#275](https://github.com/flowlog-rs/flowlog/pull/275))
- *(build)* [**breaking**] extract planner into flowlog-planner crate ([#273](https://github.com/flowlog-rs/flowlog/pull/273))
