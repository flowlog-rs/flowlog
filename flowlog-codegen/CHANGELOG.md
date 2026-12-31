# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.3.0](https://github.com/flowlog-rs/flowlog/compare/flowlog-codegen-v0.2.1...flowlog-codegen-v0.3.0) - 2026-12-31

### Added

- [**breaking**] intern recursive algebraic data type values under --str-intern ([#777](https://github.com/flowlog-rs/flowlog/pull/777))
- [**breaking**] read a variant with fields from an input ([#776](https://github.com/flowlog-rs/flowlog/pull/776))
- [**breaking**] let a fact hold a variant with fields ([#775](https://github.com/flowlog-rs/flowlog/pull/775))
- [**breaking**] support recursive algebraic data types ([#772](https://github.com/flowlog-rs/flowlog/pull/772))
- [**breaking**] add the lower, upper, trim, and index_of built-ins ([#731](https://github.com/flowlog-rs/flowlog/pull/731))
- [**breaking**] match algebraic data types against variant patterns ([#716](https://github.com/flowlog-rs/flowlog/pull/716))
- [**breaking**] build algebraic data types whose variants have fields ([#715](https://github.com/flowlog-rs/flowlog/pull/715))
- *(planner)* always plan with optimized layouts ([#745](https://github.com/flowlog-rs/flowlog/pull/745))
- *(planner)* apply layout assignments across stratum plans ([#698](https://github.com/flowlog-rs/flowlog/pull/698))
- [**breaking**] set a recursion limit, and return at it with a warning ([#664](https://github.com/flowlog-rs/flowlog/pull/664))
- read algebraic data types with fieldless variants from inputs ([#708](https://github.com/flowlog-rs/flowlog/pull/708))
- compile algebraic data types with fieldless variants ([#705](https://github.com/flowlog-rs/flowlog/pull/705))
- *(parser)* accept algebraic data types with fieldless variants ([#704](https://github.com/flowlog-rs/flowlog/pull/704))
- [**breaking**] let an input hold its rows in another column order ([#656](https://github.com/flowlog-rs/flowlog/pull/656))

### Fixed

- *(codegen)* [**breaking**] write the profile before a failure stops the run ([#667](https://github.com/flowlog-rs/flowlog/pull/667))
- [**breaking**] fail a loop that runs out of iterations instead of truncating it ([#663](https://github.com/flowlog-rs/flowlog/pull/663))
- *(planner)* name each planned step by what it computes ([#624](https://github.com/flowlog-rs/flowlog/pull/624))

### Other

- *(parser)* [**breaking**] name an algebraic data type in DataType, and keep the declarations by name ([#771](https://github.com/flowlog-rs/flowlog/pull/771))
- *(runtime)* [**breaking**] arrange keys by themselves in one operator ([#724](https://github.com/flowlog-rs/flowlog/pull/724))
- *(codegen)* look up the range a join on no key is filtered to ([#719](https://github.com/flowlog-rs/flowlog/pull/719))
- *(codegen)* prepare types from physical binding layouts ([#694](https://github.com/flowlog-rs/flowlog/pull/694))
- *(codegen)* [**breaking**] look a loop variable's keying up in static arrangements ([#687](https://github.com/flowlog-rs/flowlog/pull/687))
- *(codegen)* [**breaking**] check for a failure only where results are read ([#684](https://github.com/flowlog-rs/flowlog/pull/684))
- *(profiler)* [**breaking**] count a loop's operators by how its times are ordered ([#661](https://github.com/flowlog-rs/flowlog/pull/661))
- *(codegen)* [**breaking**] give each loop's time a type that knows its order ([#659](https://github.com/flowlog-rs/flowlog/pull/659))
- name module entries foo.rs, not foo/mod.rs ([#686](https://github.com/flowlog-rs/flowlog/pull/686))
- fix stale references and check private rustdoc links in CI ([#660](https://github.com/flowlog-rs/flowlog/pull/660))
- *(codegen)* [**breaking**] compute an incremental engine's static part once, at `()` ([#658](https://github.com/flowlog-rs/flowlog/pull/658))
- *(planner)* [**breaking**] carry a step's operation as a field ([#654](https://github.com/flowlog-rs/flowlog/pull/654))
- *(runtime)* require an abelian semiring to fold a match out ([#625](https://github.com/flowlog-rs/flowlog/pull/625))
- *(parser)* [**breaking**] keep each lattice's facts in one table ([#628](https://github.com/flowlog-rs/flowlog/pull/628))
- *(runtime)* [**breaking**] drop the flowlog_ prefix from operators ([#630](https://github.com/flowlog-rs/flowlog/pull/630))

## [0.2.1](https://github.com/flowlog-rs/flowlog/compare/flowlog-codegen-v0.2.0...flowlog-codegen-v0.2.1) - 2026-11-23

### Added

- support rows wider than 12 columns ([#635](https://github.com/flowlog-rs/flowlog/pull/635))
- let ord number a tuple ([#634](https://github.com/flowlog-rs/flowlog/pull/634))

## [0.2.0](https://github.com/flowlog-rs/flowlog/compare/flowlog-codegen-v0.1.0...flowlog-codegen-v0.2.0) - 2026-11-21

### Added

- choice domains keep one row per key of a relation ([#592](https://github.com/flowlog-rs/flowlog/pull/592))
- *(planner)* [**breaking**] map a relation binding's collapsed rows to its output by a flow ([#623](https://github.com/flowlog-rs/flowlog/pull/623))
- [**breaking**] let a relation hold its output rows in another column order ([#620](https://github.com/flowlog-rs/flowlog/pull/620))
- *(planner)* carry physical field orders in relation bindings ([#524](https://github.com/flowlog-rs/flowlog/pull/524))
- *(profiler)* report heap bytes per timely operator ([#544](https://github.com/flowlog-rs/flowlog/pull/544))

### Fixed

- *(planner)* plan a body without rows against a one-row unit ([#539](https://github.com/flowlog-rs/flowlog/pull/539))
- *(codegen)* spell out a feedback variable's row type ([#506](https://github.com/flowlog-rs/flowlog/pull/506))
- *(codegen)* cast a compound substr index in one pair of parentheses ([#500](https://github.com/flowlog-rs/flowlog/pull/500))
- merge `min<string>` and `max<string>` columns by their text ([#485](https://github.com/flowlog-rs/flowlog/pull/485))
- build a program with no input, or with every output pruned ([#484](https://github.com/flowlog-rs/flowlog/pull/484))
- define integer arithmetic in the runtime, allow type-limit comparisons ([#483](https://github.com/flowlog-rs/flowlog/pull/483))
- *(codegen)* test an atom's constants before the rule's comparisons ([#481](https://github.com/flowlog-rs/flowlog/pull/481))
- give a literal in `as()` its target's width ([#487](https://github.com/flowlog-rs/flowlog/pull/487))

### Other

- *(runtime)* [**breaking**] take an aggregate's groups as any arrangement ([#583](https://github.com/flowlog-rs/flowlog/pull/583))
- build each relation binding complete and drop its field order ([#619](https://github.com/flowlog-rs/flowlog/pull/619))
- *(runtime)* fold mutable integer aggregates in and out of one weight per group ([#596](https://github.com/flowlog-rs/flowlog/pull/596))
- *(runtime)* cancel a growing antijoin by its arms' counts ([#599](https://github.com/flowlog-rs/flowlog/pull/599))
- *(runtime)* answer append aggregates from one weight per group ([#578](https://github.com/flowlog-rs/flowlog/pull/578))
- *(runtime)* fold presence aggregates over the arranged matches ([#577](https://github.com/flowlog-rs/flowlog/pull/577))
- *(codegen)* count .printsize batches in place ([#565](https://github.com/flowlog-rs/flowlog/pull/565))
- *(runtime)* [**breaking**] order the weights and read presence as a count of one ([#575](https://github.com/flowlog-rs/flowlog/pull/575))
- *(profiler)* record metrics in flowlog-runtime, not generated code ([#564](https://github.com/flowlog-rs/flowlog/pull/564))
- *(codegen)* count .printsize rows on each worker ([#563](https://github.com/flowlog-rs/flowlog/pull/563))
- *(codegen)* name an arrangement in one place ([#561](https://github.com/flowlog-rs/flowlog/pull/561))
- *(runtime)* use timely's tuple timestamp for LexLoop ([#552](https://github.com/flowlog-rs/flowlog/pull/552))
- *(runtime)* replace lasso with an in-crate string table ([#501](https://github.com/flowlog-rs/flowlog/pull/501))
- *(planner)* generate logical dedup/aggregation on head in planning phase ([#502](https://github.com/flowlog-rs/flowlog/pull/502))

## [0.1.0](https://github.com/flowlog-rs/flowlog/releases/tag/flowlog-codegen-v0.1.0) - 2026-10-19

### Added

- [**breaking**] aggregate expressions and lattice relations ([#431](https://github.com/flowlog-rs/flowlog/pull/431))
- aggregate per rule, so a relation unions its rules' answers ([#427](https://github.com/flowlog-rs/flowlog/pull/427))
- append relations accept inserts across epochs and never delete ([#407](https://github.com/flowlog-rs/flowlog/pull/407))
- *(runtime)* [**breaking**] a mutable input is a set, not a bag ([#405](https://github.com/flowlog-rs/flowlog/pull/405))

### Fixed

- *(runtime)* [**breaking**] report a no-change epoch's count as zero at its own epoch ([#429](https://github.com/flowlog-rs/flowlog/pull/429))
- *(planner)* keep the copying step of a rule that reads one relation as it is ([#428](https://github.com/flowlog-rs/flowlog/pull/428))

### Other

- *(codegen)* merge a lattice relation's union without a dedup ([#433](https://github.com/flowlog-rs/flowlog/pull/433))
- *(codegen)* reuse presence membership for printsize ([#419](https://github.com/flowlog-rs/flowlog/pull/419))
- generate lint-clean code and allow only user-caused lints ([#402](https://github.com/flowlog-rs/flowlog/pull/402))
- *(codegen)* one fragment struct per side, and strata that compose their own head steps ([#401](https://github.com/flowlog-rs/flowlog/pull/401))
- split codegen into its own flowlog-codegen crate ([#398](https://github.com/flowlog-rs/flowlog/pull/398))
