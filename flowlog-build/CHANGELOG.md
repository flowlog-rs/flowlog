# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.9.0](https://github.com/flowlog-rs/flowlog/compare/flowlog-build-v0.8.1...flowlog-build-v0.9.0) - 2026-12-31

### Added

- [**breaking**] intern recursive algebraic data type values under --str-intern ([#777](https://github.com/flowlog-rs/flowlog/pull/777))
- [**breaking**] support recursive algebraic data types ([#772](https://github.com/flowlog-rs/flowlog/pull/772))
- *(build)* [**breaking**] return a failed run as an error from run and commit ([#726](https://github.com/flowlog-rs/flowlog/pull/726))
- [**breaking**] return compile warnings as values, and show them in cargo build ([#768](https://github.com/flowlog-rs/flowlog/pull/768))
- [**breaking**] build algebraic data types whose variants have fields ([#715](https://github.com/flowlog-rs/flowlog/pull/715))
- *(planner)* always plan with optimized layouts ([#745](https://github.com/flowlog-rs/flowlog/pull/745))
- *(planner)* enable native physical layout optimization ([#702](https://github.com/flowlog-rs/flowlog/pull/702))
- [**breaking**] set a recursion limit, and return at it with a warning ([#664](https://github.com/flowlog-rs/flowlog/pull/664))
- compile algebraic data types with fieldless variants ([#705](https://github.com/flowlog-rs/flowlog/pull/705))

### Fixed

- *(codegen)* [**breaking**] write the profile before a failure stops the run ([#667](https://github.com/flowlog-rs/flowlog/pull/667))
- [**breaking**] fail a loop that runs out of iterations instead of truncating it ([#663](https://github.com/flowlog-rs/flowlog/pull/663))
- *(build)* [**breaking**] count a mutable nullary fact's set and unset calls ([#652](https://github.com/flowlog-rs/flowlog/pull/652))

### Other

- *(codegen)* [**breaking**] check for a failure only where results are read ([#684](https://github.com/flowlog-rs/flowlog/pull/684))
- name module entries foo.rs, not foo/mod.rs ([#686](https://github.com/flowlog-rs/flowlog/pull/686))
- *(runtime)* [**breaking**] move the incremental epoch loop into the runtime ([#602](https://github.com/flowlog-rs/flowlog/pull/602))
- *(codegen)* [**breaking**] compute an incremental engine's static part once, at `()` ([#658](https://github.com/flowlog-rs/flowlog/pull/658))

## [0.8.1](https://github.com/flowlog-rs/flowlog/compare/flowlog-build-v0.8.0...flowlog-build-v0.8.1) - 2026-11-23

### Other

- drop unused dependencies and check for them in CI ([#632](https://github.com/flowlog-rs/flowlog/pull/632))

## [0.8.0](https://github.com/flowlog-rs/flowlog/compare/flowlog-build-v0.7.0...flowlog-build-v0.8.0) - 2026-11-21

### Added

- [**breaking**] let a relation hold its output rows in another column order ([#620](https://github.com/flowlog-rs/flowlog/pull/620))
- *(profiler)* report heap bytes per timely operator ([#544](https://github.com/flowlog-rs/flowlog/pull/544))

### Fixed

- build a program with no input, or with every output pruned ([#484](https://github.com/flowlog-rs/flowlog/pull/484))
- define integer arithmetic in the runtime, allow type-limit comparisons ([#483](https://github.com/flowlog-rs/flowlog/pull/483))

### Other

- *(runtime)* [**breaking**] order the weights and read presence as a count of one ([#575](https://github.com/flowlog-rs/flowlog/pull/575))
- *(profiler)* record metrics in flowlog-runtime, not generated code ([#564](https://github.com/flowlog-rs/flowlog/pull/564))
- *(runtime)* [**breaking**] broadcast incremental requests through one runtime type ([#559](https://github.com/flowlog-rs/flowlog/pull/559))
- *(compiler)* drive every incremental worker through one epoch loop ([#557](https://github.com/flowlog-rs/flowlog/pull/557))
- [**breaking**] move the incremental shell into flowlog-runtime ([#556](https://github.com/flowlog-rs/flowlog/pull/556))
- dual-license under MIT OR Apache-2.0 ([#451](https://github.com/flowlog-rs/flowlog/pull/451))

## [0.7.0](https://github.com/flowlog-rs/flowlog/compare/flowlog-build-v0.6.0...flowlog-build-v0.7.0) - 2026-10-19

### Added

- *(parser)* [**breaking**] parse a program from a string, and rename parse to parse_file ([#436](https://github.com/flowlog-rs/flowlog/pull/436))
- append relations accept inserts across epochs and never delete ([#407](https://github.com/flowlog-rs/flowlog/pull/407))
- [**breaking**] give every collection the weight of its own mutability ([#393](https://github.com/flowlog-rs/flowlog/pull/393))
- bitwise operators and power in arithmetic expressions ([#381](https://github.com/flowlog-rs/flowlog/pull/381))

### Fixed

- *(runtime)* [**breaking**] report a no-change epoch's count as zero at its own epoch ([#429](https://github.com/flowlog-rs/flowlog/pull/429))

### Other

- generate lint-clean code and allow only user-caused lints ([#402](https://github.com/flowlog-rs/flowlog/pull/402))
- *(codegen)* one fragment struct per side, and strata that compose their own head steps ([#401](https://github.com/flowlog-rs/flowlog/pull/401))
- split codegen into its own flowlog-codegen crate ([#398](https://github.com/flowlog-rs/flowlog/pull/398))
- codegen cleanups deferred from the mutability sweep ([#396](https://github.com/flowlog-rs/flowlog/pull/396))
- *(runtime)* [**breaking**] name update weights by relation class ([#354](https://github.com/flowlog-rs/flowlog/pull/354))

## [0.6.0](https://github.com/flowlog-rs/flowlog/compare/flowlog-build-v0.5.0...flowlog-build-v0.6.0) - 2026-09-23

### Added

- *(planner)* share collections across rules by canonical form ([#374](https://github.com/flowlog-rs/flowlog/pull/374))

### Fixed

- *(runtime)* [**breaking**] emit zero for empty global count and sum ([#360](https://github.com/flowlog-rs/flowlog/pull/360))

### Other

- [**breaking**] goodbye SIP ([#365](https://github.com/flowlog-rs/flowlog/pull/365))
- *(runtime)* [**breaking**] unify dedup dispatch by diff and timestamp ([#353](https://github.com/flowlog-rs/flowlog/pull/353))

## [0.5.0](https://github.com/flowlog-rs/flowlog/compare/flowlog-build-v0.4.0...flowlog-build-v0.5.0) - 2026-09-14

### Added

- *(compiler)* allow runtime input and output directory overrides ([#330](https://github.com/flowlog-rs/flowlog/pull/330))
- *(compiler)* [**breaking**] report `.printsize` on stdout, route `-D -` to stdout, split output by sink ([#309](https://github.com/flowlog-rs/flowlog/pull/309))
- *(runtime)* own group-by aggregation ([#284](https://github.com/flowlog-rs/flowlog/pull/284))
- *(runtime)* own set-semantics dedup and antijoin ([#283](https://github.com/flowlog-rs/flowlog/pull/283))
- *(runtime)* add FlowLog join and map operators ([#282](https://github.com/flowlog-rs/flowlog/pull/282))
- *(profiler)* periodically flush metrics during incremental commits ([#267](https://github.com/flowlog-rs/flowlog/pull/267))
- *(profiler)* periodically flush metrics during batch runs ([#246](https://github.com/flowlog-rs/flowlog/pull/246))
- *(profiler)* record plan graph in codegen and read metrics back in… ([#242](https://github.com/flowlog-rs/flowlog/pull/242))
- *(planner)* fuse spanning equality comparisons into join keys ([#219](https://github.com/flowlog-rs/flowlog/pull/219))

### Fixed

- *(codegen)* deterministic `ord` via single-thread fact interning ([#208](https://github.com/flowlog-rs/flowlog/pull/208))

### Other

- *(runtime)* centralize relation output ([#336](https://github.com/flowlog-rs/flowlog/pull/336))
- *(runtime)* move relation declarations to shared I/O ([#335](https://github.com/flowlog-rs/flowlog/pull/335))
- *(runtime)* centralize relation input loading across frontends ([#334](https://github.com/flowlog-rs/flowlog/pull/334))
- *(parser)* [**breaking**] resolve io directive parameters into typed sources ([#308](https://github.com/flowlog-rs/flowlog/pull/308))
- [**breaking**] drop extended execution modes and loop blocks ([#286](https://github.com/flowlog-rs/flowlog/pull/286))
- *(build)* [**breaking**] extract planner into flowlog-planner crate ([#273](https://github.com/flowlog-rs/flowlog/pull/273))
- release ([#264](https://github.com/flowlog-rs/flowlog/pull/264))
- *(release)* prep first crates.io publish; flowlog-compiler 0.5.0 ([#268](https://github.com/flowlog-rs/flowlog/pull/268))
- Migrate to differential-dataflow 0.25 / timely 0.31 ([#227](https://github.com/flowlog-rs/flowlog/pull/227))
- fold flowlog-typechecker into flowlog-parser ([#224](https://github.com/flowlog-rs/flowlog/pull/224))
- *(codegen)* emit in-place filter/map_in_place for type-preserving row transforms ([#220](https://github.com/flowlog-rs/flowlog/pull/220))
- *(typechecker)* post-typecheck constant folding pass ([#209](https://github.com/flowlog-rs/flowlog/pull/209))
- extract `flowlog-typechecker` crate; per-site spelling in type errors ([#202](https://github.com/flowlog-rs/flowlog/pull/202))
- *(codegen)* elide identity projections (drop no-op flat_maps) ([#200](https://github.com/flowlog-rs/flowlog/pull/200))
- *(codegen)* fuse chained unions into a single n-ary concatenate ([#205](https://github.com/flowlog-rs/flowlog/pull/205))
- *(codegen)* use threshold_total for outer-scope dedup in incremental mode ([#201](https://github.com/flowlog-rs/flowlog/pull/201)) ([#201](https://github.com/flowlog-rs/flowlog/pull/201))
- factor out `flowlog-common` and `flowlog-parser` ([#196](https://github.com/flowlog-rs/flowlog/pull/196))
- Extended profiler follow-ups ([#192](https://github.com/flowlog-rs/flowlog/pull/192))
- support tuple syntax ([#194](https://github.com/flowlog-rs/flowlog/pull/194))

## [0.4.0](https://github.com/flowlog-rs/flowlog/compare/flowlog-build-v0.3.4...flowlog-build-v0.4.0) - 2026-07-26

### Breaking

- generated code targets timely 0.31 / differential-dataflow 0.25 ([#227](https://github.com/flowlog-rs/flowlog/pull/227)); pair with flowlog-runtime 0.3

### Added

- *(profiler)* periodically flush metrics during incremental commits ([#267](https://github.com/flowlog-rs/flowlog/pull/267))
- *(profiler)* periodically flush metrics during batch runs ([#246](https://github.com/flowlog-rs/flowlog/pull/246))
- *(profiler)* record plan graph in codegen and read metrics back in… ([#242](https://github.com/flowlog-rs/flowlog/pull/242))
- *(planner)* fuse spanning equality comparisons into join keys ([#219](https://github.com/flowlog-rs/flowlog/pull/219))

### Fixed

- *(codegen)* deterministic `ord` via single-thread fact interning ([#208](https://github.com/flowlog-rs/flowlog/pull/208))

### Other

- *(release)* prep first crates.io publish; flowlog-compiler 0.5.0 ([#268](https://github.com/flowlog-rs/flowlog/pull/268))
- Migrate to differential-dataflow 0.25 / timely 0.31 ([#227](https://github.com/flowlog-rs/flowlog/pull/227))
- fold flowlog-typechecker into flowlog-parser ([#224](https://github.com/flowlog-rs/flowlog/pull/224))
- *(codegen)* emit in-place filter/map_in_place for type-preserving row transforms ([#220](https://github.com/flowlog-rs/flowlog/pull/220))
- *(typechecker)* post-typecheck constant folding pass ([#209](https://github.com/flowlog-rs/flowlog/pull/209))
- extract `flowlog-typechecker` crate; per-site spelling in type errors ([#202](https://github.com/flowlog-rs/flowlog/pull/202))
- *(codegen)* elide identity projections (drop no-op flat_maps) ([#200](https://github.com/flowlog-rs/flowlog/pull/200))
- *(codegen)* fuse chained unions into a single n-ary concatenate ([#205](https://github.com/flowlog-rs/flowlog/pull/205))
- *(codegen)* use threshold_total for outer-scope dedup in incremental mode ([#201](https://github.com/flowlog-rs/flowlog/pull/201)) ([#201](https://github.com/flowlog-rs/flowlog/pull/201))
- factor out `flowlog-common` and `flowlog-parser` ([#196](https://github.com/flowlog-rs/flowlog/pull/196))
- Extended profiler follow-ups ([#192](https://github.com/flowlog-rs/flowlog/pull/192))
- support tuple syntax ([#194](https://github.com/flowlog-rs/flowlog/pull/194))

## [0.3.4](https://github.com/flowlog-rs/flowlog/compare/flowlog-build-v0.3.3...flowlog-build-v0.3.4) - 2026-06-18

### Fixed

- *(parser)* reject non-constant ground facts instead of panicking ([#184](https://github.com/flowlog-rs/flowlog/pull/184))

### Other

- add typos spell-check gate

## [0.3.3](https://github.com/flowlog-rs/flowlog/compare/flowlog-build-v0.3.2...flowlog-build-v0.3.3) - 2026-06-13

### Other

- flatten workspace — move crates from crates/ to repo root

## [0.3.2](https://github.com/flowlog-rs/flowlog/compare/flowlog-build-v0.3.1...flowlog-build-v0.3.2) - 2026-06-12

### Other

- *(planner)* share arrangements across rules via content-canonical materialization ([#148](https://github.com/flowlog-rs/flowlog/pull/148))
- faster, leaner string `.output` (combines #135 + #136) ([#137](https://github.com/flowlog-rs/flowlog/pull/137))

## [0.3.1](https://github.com/flowlog-rs/flowlog/compare/flowlog-build-v0.3.0...flowlog-build-v0.3.1) - 2026-06-07

### Added

- *(engine)* bridge Datalog/Soufflé gaps for DOOP end-to-end compilation ([#130](https://github.com/flowlog-rs/flowlog/pull/130))
- support multi-head/multi-body rules in .comp bodies
- several features make doop migration easier
- support  hint

### Fixed

- *(codegen)* escape relation names that collide with Rust keywords ([#131](https://github.com/flowlog-rs/flowlog/pull/131))
- comp-internal directive targeting an enclosing/global relation
- resolve qualified references to sibling/enclosing-scope instances
- resolve component-local .type aliases as bare attribute types
- non texture order type inference in .comp
- cargo clippy
- *(codegen)* bridge Spur/String at UDF boundary under --str-intern ([#118](https://github.com/flowlog-rs/flowlog/pull/118))

## [0.3.0](https://github.com/flowlog-rs/flowlog/compare/flowlog-build-v0.2.3...flowlog-build-v0.3.0) - 2026-05-27

### Added

- `override` keyword in `.comp`
- support OR predicates
- support template
- support subtype
- build in function
- support escape string
- *(planner)* inter-stratum sharing ([#112](https://github.com/flowlog-rs/flowlog/pull/112))

### Fixed

- non recursive pre seed IDB error
- cargo clippy

## [0.2.3](https://github.com/flowlog-rs/flowlog/compare/flowlog-build-v0.2.2...flowlog-build-v0.2.3) - 2026-05-10

### Fixed

- *(planner)* key TransformationInfo Eq/Hash on output fingerprint ([#108](https://github.com/flowlog-rs/flowlog/pull/108))

### Other

- *(parser)* tidy AST/Display/Parser impls + new round-trip test ([#104](https://github.com/flowlog-rs/flowlog/pull/104))
- *(errors)* tidy diagnostic formatting + label boilerplate ([#105](https://github.com/flowlog-rs/flowlog/pull/105))
- *(planner)* extract helpers across rule planner + transformations ([#106](https://github.com/flowlog-rs/flowlog/pull/106))
- split correctness from perf; modular harness for the correctness surface ([#101](https://github.com/flowlog-rs/flowlog/pull/101))
- *(imports)* consolidate and regroup `use` blocks across the workspace
- *(docs)* fix stale and misleading doc comments
- *(idiomatic)* small idiomatic-Rust rewrites across the workspace
- *(dry)* extract small DRY helpers across catalog/parser/planner/profiler
