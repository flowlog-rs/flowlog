# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.8.0](https://github.com/flowlog-rs/flowlog/compare/flowlog-runtime-v0.7.1...flowlog-runtime-v0.8.0) - 2026-12-31

### Added

- [**breaking**] intern recursive algebraic data type values under --str-intern ([#777](https://github.com/flowlog-rs/flowlog/pull/777))
- [**breaking**] read a variant with fields from an input ([#776](https://github.com/flowlog-rs/flowlog/pull/776))
- [**breaking**] support recursive algebraic data types ([#772](https://github.com/flowlog-rs/flowlog/pull/772))
- *(build)* [**breaking**] return a failed run as an error from run and commit ([#726](https://github.com/flowlog-rs/flowlog/pull/726))
- [**breaking**] add the lower, upper, trim, and index_of built-ins ([#731](https://github.com/flowlog-rs/flowlog/pull/731))
- [**breaking**] build algebraic data types whose variants have fields ([#715](https://github.com/flowlog-rs/flowlog/pull/715))
- [**breaking**] set a recursion limit, and return at it with a warning ([#664](https://github.com/flowlog-rs/flowlog/pull/664))
- read algebraic data types with fieldless variants from inputs ([#708](https://github.com/flowlog-rs/flowlog/pull/708))
- compile algebraic data types with fieldless variants ([#705](https://github.com/flowlog-rs/flowlog/pull/705))
- *(profiler)* report arrangement records per operator ([#566](https://github.com/flowlog-rs/flowlog/pull/566))
- [**breaking**] let an input hold its rows in another column order ([#656](https://github.com/flowlog-rs/flowlog/pull/656))

### Fixed

- *(deps)* update rust crate rusqlite to 0.44 ([#737](https://github.com/flowlog-rs/flowlog/pull/737))
- [**breaking**] fail a loop that runs out of iterations instead of truncating it ([#663](https://github.com/flowlog-rs/flowlog/pull/663))

### Other

- *(runtime)* reuse set arrangements for total-order presence dedup ([#784](https://github.com/flowlog-rs/flowlog/pull/784))
- *(runtime)* [**breaking**] arrange keys by themselves in one operator ([#724](https://github.com/flowlog-rs/flowlog/pull/724))
- *(codegen)* look up the range a join on no key is filtered to ([#719](https://github.com/flowlog-rs/flowlog/pull/719))
- *(codegen)* [**breaking**] look a loop variable's keying up in static arrangements ([#687](https://github.com/flowlog-rs/flowlog/pull/687))
- *(runtime)* list the recursion limit among what callers use ([#685](https://github.com/flowlog-rs/flowlog/pull/685))
- *(codegen)* [**breaking**] check for a failure only where results are read ([#684](https://github.com/flowlog-rs/flowlog/pull/684))
- name module entries foo.rs, not foo/mod.rs ([#686](https://github.com/flowlog-rs/flowlog/pull/686))
- fix stale references and check private rustdoc links in CI ([#660](https://github.com/flowlog-rs/flowlog/pull/660))
- *(runtime)* [**breaking**] move the incremental epoch loop into the runtime ([#602](https://github.com/flowlog-rs/flowlog/pull/602))
- *(codegen)* [**breaking**] compute an incremental engine's static part once, at `()` ([#658](https://github.com/flowlog-rs/flowlog/pull/658))
- *(runtime)* rename the Semiring trait to Accumulator ([#626](https://github.com/flowlog-rs/flowlog/pull/626))
- *(runtime)* require an abelian semiring to fold a match out ([#625](https://github.com/flowlog-rs/flowlog/pull/625))
- list every crate and how the runtime is depended on ([#601](https://github.com/flowlog-rs/flowlog/pull/601))
- *(runtime)* [**breaking**] drop the flowlog_ prefix from operators ([#630](https://github.com/flowlog-rs/flowlog/pull/630))
- replace per-type macros with generics ([#631](https://github.com/flowlog-rs/flowlog/pull/631))

## [0.7.1](https://github.com/flowlog-rs/flowlog/compare/flowlog-runtime-v0.7.0...flowlog-runtime-v0.7.1) - 2026-11-23

### Added

- support rows wider than 12 columns ([#635](https://github.com/flowlog-rs/flowlog/pull/635))
- let ord number a tuple ([#634](https://github.com/flowlog-rs/flowlog/pull/634))

### Other

- fix drift between CI, tooling, and the code ([#633](https://github.com/flowlog-rs/flowlog/pull/633))

## [0.7.0](https://github.com/flowlog-rs/flowlog/compare/flowlog-runtime-v0.6.0...flowlog-runtime-v0.7.0) - 2026-11-21

### Added

- choice domains keep one row per key of a relation ([#592](https://github.com/flowlog-rs/flowlog/pull/592))
- *(runtime)* add a choice operator ([#591](https://github.com/flowlog-rs/flowlog/pull/591))
- *(runtime)* sum each extreme by picking the term that wins ([#608](https://github.com/flowlog-rs/flowlog/pull/608))
- *(runtime)* require an idempotent semiring for a lattice merge ([#607](https://github.com/flowlog-rs/flowlog/pull/607))
- [**breaking**] let a relation hold its output rows in another column order ([#620](https://github.com/flowlog-rs/flowlog/pull/620))
- *(runtime)* add a lookup that keeps the rows absent from an arrangement ([#580](https://github.com/flowlog-rs/flowlog/pull/580))
- *(runtime)* a lookup that probes an arrangement with a stream of rows ([#450](https://github.com/flowlog-rs/flowlog/pull/450))
- *(profiler)* report heap bytes per timely operator ([#544](https://github.com/flowlog-rs/flowlog/pull/544))
- *(sqlite)* read and write interned strings as dictionary ids ([#503](https://github.com/flowlog-rs/flowlog/pull/503))

### Fixed

- *(runtime)* answer mutable aggregates as static ones do ([#587](https://github.com/flowlog-rs/flowlog/pull/587))
- *(deps)* update rust crate rusqlite to 0.43 ([#617](https://github.com/flowlog-rs/flowlog/pull/617))
- *(planner)* plan a body without rows against a one-row unit ([#539](https://github.com/flowlog-rs/flowlog/pull/539))
- merge `min<string>` and `max<string>` columns by their text ([#485](https://github.com/flowlog-rs/flowlog/pull/485))
- *(runtime)* never project the rows a negation removes ([#482](https://github.com/flowlog-rs/flowlog/pull/482))
- define integer arithmetic in the runtime, allow type-limit comparisons ([#483](https://github.com/flowlog-rs/flowlog/pull/483))
- *(runtime)* accept aggregate matches arranged by the key alone ([#478](https://github.com/flowlog-rs/flowlog/pull/478))
- *(runtime)* wrap `^` exactly for an exponent past `u32` ([#489](https://github.com/flowlog-rs/flowlog/pull/489))
- *(runtime)* keep `1 ^ e` and `-1 ^ e` exact for a negative exponent ([#480](https://github.com/flowlog-rs/flowlog/pull/480))
- *(runtime)* skip keys interned while the output snapshot is built ([#493](https://github.com/flowlog-rs/flowlog/pull/493))
- *(deps)* update rust crate rusqlite to 0.41 ([#461](https://github.com/flowlog-rs/flowlog/pull/461))
- *(runtime)* [**breaking**] refuse bad input and return load errors instead of skipping ([#454](https://github.com/flowlog-rs/flowlog/pull/454))

### Other

- *(runtime)* [**breaking**] take an aggregate's groups as any arrangement ([#583](https://github.com/flowlog-rs/flowlog/pull/583))
- *(runtime)* multiply row weights with Differential's Multiply ([#606](https://github.com/flowlog-rs/flowlog/pull/606))
- *(runtime)* fold mutable integer aggregates in and out of one weight per group ([#596](https://github.com/flowlog-rs/flowlog/pull/596))
- *(runtime)* cancel a growing antijoin by its arms' counts ([#599](https://github.com/flowlog-rs/flowlog/pull/599))
- *(runtime)* look up a static antijoin filter instead of cancelling ([#581](https://github.com/flowlog-rs/flowlog/pull/581))
- *(runtime)* answer append aggregates from one weight per group ([#578](https://github.com/flowlog-rs/flowlog/pull/578))
- *(runtime)* answer lookups in keyed groups per time, under fuel ([#588](https://github.com/flowlog-rs/flowlog/pull/588))
- *(runtime)* fold presence aggregates over the arranged matches ([#577](https://github.com/flowlog-rs/flowlog/pull/577))
- *(runtime)* [**breaking**] order the weights and read presence as a count of one ([#575](https://github.com/flowlog-rs/flowlog/pull/575))
- *(profiler)* record metrics in flowlog-runtime, not generated code ([#564](https://github.com/flowlog-rs/flowlog/pull/564))
- *(runtime)* [**breaking**] broadcast incremental requests through one runtime type ([#559](https://github.com/flowlog-rs/flowlog/pull/559))
- *(compiler)* drive every incremental worker through one epoch loop ([#557](https://github.com/flowlog-rs/flowlog/pull/557))
- [**breaking**] move the incremental shell into flowlog-runtime ([#556](https://github.com/flowlog-rs/flowlog/pull/556))
- *(runtime)* read past batches with differential's batches_through ([#562](https://github.com/flowlog-rs/flowlog/pull/562))
- *(runtime)* name the advancing total clocks once ([#560](https://github.com/flowlog-rs/flowlog/pull/560))
- *(runtime)* pin the profiler's Batch check to arrangement channels ([#553](https://github.com/flowlog-rs/flowlog/pull/553))
- *(runtime)* use timely's tuple timestamp for LexLoop ([#552](https://github.com/flowlog-rs/flowlog/pull/552))
- *(runtime)* arrange sets through differential's arrange_core ([#545](https://github.com/flowlog-rs/flowlog/pull/545))
- *(compiler)* reach timely through flowlog-runtime's re-exports ([#546](https://github.com/flowlog-rs/flowlog/pull/546))
- *(runtime)* guard what the runtime assumes of timely and differential ([#547](https://github.com/flowlog-rs/flowlog/pull/547))
- *(deps)* [**breaking**] migrate to differential-dataflow 0.26 and timely 0.32 ([#543](https://github.com/flowlog-rs/flowlog/pull/543))
- *(runtime)* commit SQLite output without waiting for the disk ([#519](https://github.com/flowlog-rs/flowlog/pull/519))
- *(runtime)* replace lasso with an in-crate string table ([#501](https://github.com/flowlog-rs/flowlog/pull/501))
- *(runtime)* merge ordered outputs with a loser tree and sort their batches in parallel ([#517](https://github.com/flowlog-rs/flowlog/pull/517))
- *(runtime)* cache interner lookups per thread ([#499](https://github.com/flowlog-rs/flowlog/pull/499))
- dual-license under MIT OR Apache-2.0 ([#451](https://github.com/flowlog-rs/flowlog/pull/451))

## [0.6.0](https://github.com/flowlog-rs/flowlog/compare/flowlog-runtime-v0.5.0...flowlog-runtime-v0.6.0) - 2026-10-19

### Added

- [**breaking**] aggregate expressions and lattice relations ([#431](https://github.com/flowlog-rs/flowlog/pull/431))
- append relations accept inserts across epochs and never delete ([#407](https://github.com/flowlog-rs/flowlog/pull/407))
- *(runtime)* [**breaking**] a mutable input is a set, not a bag ([#405](https://github.com/flowlog-rs/flowlog/pull/405))
- *(compiler)* [**breaking**] insert and delete replace put and file in the shell ([#403](https://github.com/flowlog-rs/flowlog/pull/403))
- [**breaking**] give every collection the weight of its own mutability ([#393](https://github.com/flowlog-rs/flowlog/pull/393))
- bitwise operators and power in arithmetic expressions ([#381](https://github.com/flowlog-rs/flowlog/pull/381))

### Fixed

- *(runtime)* [**breaking**] report a no-change epoch's count as zero at its own epoch ([#429](https://github.com/flowlog-rs/flowlog/pull/429))

### Other

- split codegen into its own flowlog-codegen crate ([#398](https://github.com/flowlog-rs/flowlog/pull/398))
- *(tests)* merge the batch and inc fixture directories ([#394](https://github.com/flowlog-rs/flowlog/pull/394))
- *(runtime)* [**breaking**] name update weights by relation class ([#354](https://github.com/flowlog-rs/flowlog/pull/354))

## [0.5.0](https://github.com/flowlog-rs/flowlog/compare/flowlog-runtime-v0.4.0...flowlog-runtime-v0.5.0) - 2026-09-23

### Fixed

- *(runtime)* [**breaking**] preserve whitespace in text string fields ([#364](https://github.com/flowlog-rs/flowlog/pull/364))
- *(runtime)* [**breaking**] emit zero for empty global count and sum ([#360](https://github.com/flowlog-rs/flowlog/pull/360))

### Other

- *(runtime)* [**breaking**] unify dedup dispatch by diff and timestamp ([#353](https://github.com/flowlog-rs/flowlog/pull/353))

## [0.4.0](https://github.com/flowlog-rs/flowlog/compare/flowlog-runtime-v0.3.0...flowlog-runtime-v0.4.0) - 2026-09-14

### Added

- add SQLite I/O for compiled programs ([#337](https://github.com/flowlog-rs/flowlog/pull/337))
- *(compiler)* allow runtime input and output directory overrides ([#330](https://github.com/flowlog-rs/flowlog/pull/330))
- *(runtime)* own group-by aggregation ([#284](https://github.com/flowlog-rs/flowlog/pull/284))
- *(runtime)* own set-semantics dedup and antijoin ([#283](https://github.com/flowlog-rs/flowlog/pull/283))
- *(runtime)* add FlowLog join and map operators ([#282](https://github.com/flowlog-rs/flowlog/pull/282))

### Other

- *(runtime)* centralize relation output ([#336](https://github.com/flowlog-rs/flowlog/pull/336))
- *(runtime)* move relation declarations to shared I/O ([#335](https://github.com/flowlog-rs/flowlog/pull/335))
- *(runtime)* centralize relation input loading across frontends ([#334](https://github.com/flowlog-rs/flowlog/pull/334))
- [**breaking**] drop extended execution modes and loop blocks ([#286](https://github.com/flowlog-rs/flowlog/pull/286))

## [0.3.0](https://github.com/flowlog-rs/flowlog/compare/flowlog-runtime-v0.2.5...flowlog-runtime-v0.3.0) - 2026-07-26

### Breaking

- the re-exported `timely` and `differential-dataflow` move to 0.31 / 0.25 ([#227](https://github.com/flowlog-rs/flowlog/pull/227)); projects generated against the 0.30 / 0.24 line should stay on flowlog-runtime 0.2

### Added

- *(profiler)* periodically flush metrics during batch runs ([#246](https://github.com/flowlog-rs/flowlog/pull/246))

### Other

- *(release)* prep first crates.io publish; flowlog-compiler 0.5.0 ([#268](https://github.com/flowlog-rs/flowlog/pull/268))
- factor out `flowlog-common` and `flowlog-parser` ([#196](https://github.com/flowlog-rs/flowlog/pull/196))
- Extended profiler follow-ups ([#192](https://github.com/flowlog-rs/flowlog/pull/192))

## [0.2.5](https://github.com/flowlog-rs/flowlog/compare/flowlog-runtime-v0.2.4...flowlog-runtime-v0.2.5) - 2026-06-13

### Other

- flatten workspace — move crates from crates/ to repo root

## [0.2.4](https://github.com/flowlog-rs/flowlog/compare/flowlog-runtime-v0.2.3...flowlog-runtime-v0.2.4) - 2026-06-12

### Other

- faster, leaner string `.output` (combines #135 + #136) ([#137](https://github.com/flowlog-rs/flowlog/pull/137))
- release flowlog-runtime v0.2.3, flowlog-build v0.3.1, flowlog-compiler v0.4.1 ([#133](https://github.com/flowlog-rs/flowlog/pull/133))

## [0.2.3](https://github.com/flowlog-rs/flowlog/compare/flowlog-runtime-v0.2.2...flowlog-runtime-v0.2.3) - 2026-06-07

### Added

- *(engine)* bridge Datalog/Soufflé gaps for DOOP end-to-end compilation ([#130](https://github.com/flowlog-rs/flowlog/pull/130))

### Other

- Migrate to differential-dataflow 0.24 / timely 0.30

## [0.2.2](https://github.com/flowlog-rs/flowlog/compare/flowlog-runtime-v0.2.1...flowlog-runtime-v0.2.2) - 2026-05-10

### Other

- split correctness from perf; modular harness for the correctness surface ([#101](https://github.com/flowlog-rs/flowlog/pull/101))
