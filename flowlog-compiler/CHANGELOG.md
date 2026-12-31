# Changelog

## [Unreleased]

## [0.10.0](https://github.com/flowlog-rs/flowlog/compare/flowlog-compiler-v0.9.1...flowlog-compiler-v0.10.0) - 2026-12-31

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
- *(profiler)* report arrangement records per operator ([#566](https://github.com/flowlog-rs/flowlog/pull/566))
- [**breaking**] read a variant with fields from an input ([#776](https://github.com/flowlog-rs/flowlog/pull/776))
- [**breaking**] let a fact hold a variant with fields ([#775](https://github.com/flowlog-rs/flowlog/pull/775))
- [**breaking**] add the lower, upper, trim, and index_of built-ins ([#731](https://github.com/flowlog-rs/flowlog/pull/731))
- [**breaking**] match algebraic data types against variant patterns ([#716](https://github.com/flowlog-rs/flowlog/pull/716))
- *(planner)* apply layout assignments across stratum plans ([#698](https://github.com/flowlog-rs/flowlog/pull/698))
- read algebraic data types with fieldless variants from inputs ([#708](https://github.com/flowlog-rs/flowlog/pull/708))
- *(parser)* accept algebraic data types with fieldless variants ([#704](https://github.com/flowlog-rs/flowlog/pull/704))
- [**breaking**] let an input hold its rows in another column order ([#656](https://github.com/flowlog-rs/flowlog/pull/656))
- *(parser)* let a cycle of algebraic data types pass through an alias ([#774](https://github.com/flowlog-rs/flowlog/pull/774))
- [**breaking**] keep a name of sibling aggregates apart ([#753](https://github.com/flowlog-rs/flowlog/pull/753))
- [**breaking**] let a pattern in an aggregate's braces hold a `_` ([#752](https://github.com/flowlog-rs/flowlog/pull/752))
- *(parser)* accept union types, `.type U = A | B` ([#691](https://github.com/flowlog-rs/flowlog/pull/691))
- *(planner)* add bounded randomized layout search ([#701](https://github.com/flowlog-rs/flowlog/pull/701))
- *(planner)* add local layout alignment operations ([#700](https://github.com/flowlog-rs/flowlog/pull/700))
- *(planner)* model native layout conversion costs ([#699](https://github.com/flowlog-rs/flowlog/pull/699))
- *(planner)* rewrite binding collapse layouts and adapt direct seeds ([#697](https://github.com/flowlog-rs/flowlog/pull/697))
- *(planner)* rewrite transformation layouts with expressions and metadata ([#696](https://github.com/flowlog-rs/flowlog/pull/696))

### Fixed

- *(codegen)* [**breaking**] write the profile before a failure stops the run ([#667](https://github.com/flowlog-rs/flowlog/pull/667))
- [**breaking**] fail a loop that runs out of iterations instead of truncating it ([#663](https://github.com/flowlog-rs/flowlog/pull/663))
- *(planner)* name each planned step by what it computes ([#624](https://github.com/flowlog-rs/flowlog/pull/624))
- *(parser)* show a diagnostic in the file its text was written in ([#770](https://github.com/flowlog-rs/flowlog/pull/770))
- *(parser)* refuse component instances nested past a limit ([#683](https://github.com/flowlog-rs/flowlog/pull/683))
- *(parser)* [**breaking**] refuse an extern function named after a built-in ([#730](https://github.com/flowlog-rs/flowlog/pull/730))
- *(parser)* [**breaking**] refuse a variable that only a cast reads ([#755](https://github.com/flowlog-rs/flowlog/pull/755))
- *(parser)* [**breaking**] type-check an assignment that nothing reads ([#742](https://github.com/flowlog-rs/flowlog/pull/742))
- *(parser)* [**breaking**] settle aggregate widths over the whole rule ([#746](https://github.com/flowlog-rs/flowlog/pull/746))
- *(parser)* resolve a type name wherever the type is declared ([#693](https://github.com/flowlog-rs/flowlog/pull/693))
- *(parser)* bind a supertype's argument in an inherited tuple `.type` ([#679](https://github.com/flowlog-rs/flowlog/pull/679))
- *(parser)* [**breaking**] check a component's directives with the top-level ones ([#669](https://github.com/flowlog-rs/flowlog/pull/669))
- *(planner)* [**breaking**] limit where a lattice value may go inside its recursion ([#688](https://github.com/flowlog-rs/flowlog/pull/688))
- *(deps)* update rust crate rusqlite to 0.44 ([#737](https://github.com/flowlog-rs/flowlog/pull/737))

### Other

- *(codegen)* [**breaking**] check for a failure only where results are read ([#684](https://github.com/flowlog-rs/flowlog/pull/684))
- name module entries foo.rs, not foo/mod.rs ([#686](https://github.com/flowlog-rs/flowlog/pull/686))
- fix stale references and check private rustdoc links in CI ([#660](https://github.com/flowlog-rs/flowlog/pull/660))
- *(runtime)* [**breaking**] move the incremental epoch loop into the runtime ([#602](https://github.com/flowlog-rs/flowlog/pull/602))
- *(codegen)* [**breaking**] compute an incremental engine's static part once, at `()` ([#658](https://github.com/flowlog-rs/flowlog/pull/658))
- *(parser)* [**breaking**] name an algebraic data type in DataType, and keep the declarations by name ([#771](https://github.com/flowlog-rs/flowlog/pull/771))
- *(runtime)* [**breaking**] arrange keys by themselves in one operator ([#724](https://github.com/flowlog-rs/flowlog/pull/724))
- *(codegen)* look up the range a join on no key is filtered to ([#719](https://github.com/flowlog-rs/flowlog/pull/719))
- *(codegen)* prepare types from physical binding layouts ([#694](https://github.com/flowlog-rs/flowlog/pull/694))
- *(codegen)* [**breaking**] look a loop variable's keying up in static arrangements ([#687](https://github.com/flowlog-rs/flowlog/pull/687))
- *(profiler)* [**breaking**] count a loop's operators by how its times are ordered ([#661](https://github.com/flowlog-rs/flowlog/pull/661))
- *(codegen)* [**breaking**] give each loop's time a type that knows its order ([#659](https://github.com/flowlog-rs/flowlog/pull/659))
- *(planner)* [**breaking**] carry a step's operation as a field ([#654](https://github.com/flowlog-rs/flowlog/pull/654))
- *(runtime)* require an abelian semiring to fold a match out ([#625](https://github.com/flowlog-rs/flowlog/pull/625))
- *(parser)* [**breaking**] keep each lattice's facts in one table ([#628](https://github.com/flowlog-rs/flowlog/pull/628))
- *(runtime)* [**breaking**] drop the flowlog_ prefix from operators ([#630](https://github.com/flowlog-rs/flowlog/pull/630))
- *(parser)* split cast lowering from the subtype pass and name both passes alike ([#690](https://github.com/flowlog-rs/flowlog/pull/690))
- *(parser)* build a program from one list of items ([#681](https://github.com/flowlog-rs/flowlog/pull/681))
- *(parser)* [**breaking**] lower a component's `.decl` with the top-level one ([#678](https://github.com/flowlog-rs/flowlog/pull/678))
- list every crate and how the runtime is depended on ([#601](https://github.com/flowlog-rs/flowlog/pull/601))
- replace per-type macros with generics ([#631](https://github.com/flowlog-rs/flowlog/pull/631))
- *(runtime)* reuse set arrangements for total-order presence dedup ([#784](https://github.com/flowlog-rs/flowlog/pull/784))
- *(runtime)* rename the Semiring trait to Accumulator ([#626](https://github.com/flowlog-rs/flowlog/pull/626))
- *(runtime)* list the recursion limit among what callers use ([#685](https://github.com/flowlog-rs/flowlog/pull/685))

## [0.9.1](https://github.com/flowlog-rs/flowlog/compare/flowlog-compiler-v0.9.0...flowlog-compiler-v0.9.1) - 2026-11-23

### Added

- support rows wider than 12 columns ([#635](https://github.com/flowlog-rs/flowlog/pull/635))
- let ord number a tuple ([#634](https://github.com/flowlog-rs/flowlog/pull/634))

### Other

- update Cargo.lock dependencies
- fix drift between CI, tooling, and the code ([#633](https://github.com/flowlog-rs/flowlog/pull/633))
- drop unused dependencies and check for them in CI ([#632](https://github.com/flowlog-rs/flowlog/pull/632))

## [0.9.0](https://github.com/flowlog-rs/flowlog/compare/flowlog-compiler-v0.8.0...flowlog-compiler-v0.9.0) - 2026-11-21

### Added

- [**breaking**] let a relation hold its output rows in another column order ([#620](https://github.com/flowlog-rs/flowlog/pull/620))
- *(profiler)* report heap bytes per timely operator ([#544](https://github.com/flowlog-rs/flowlog/pull/544))
- *(sqlite)* read and write interned strings as dictionary ids ([#503](https://github.com/flowlog-rs/flowlog/pull/503))
- choice domains keep one row per key of a relation ([#592](https://github.com/flowlog-rs/flowlog/pull/592))
- *(planner)* [**breaking**] map a relation binding's collapsed rows to its output by a flow ([#623](https://github.com/flowlog-rs/flowlog/pull/623))
- *(planner)* carry physical field orders in relation bindings ([#524](https://github.com/flowlog-rs/flowlog/pull/524))
- *(planner)* order joins along a join tree and avoid cross products ([#448](https://github.com/flowlog-rs/flowlog/pull/448))
- *(runtime)* add a choice operator ([#591](https://github.com/flowlog-rs/flowlog/pull/591))
- *(runtime)* sum each extreme by picking the term that wins ([#608](https://github.com/flowlog-rs/flowlog/pull/608))
- *(runtime)* require an idempotent semiring for a lattice merge ([#607](https://github.com/flowlog-rs/flowlog/pull/607))
- *(runtime)* add a lookup that keeps the rows absent from an arrangement ([#580](https://github.com/flowlog-rs/flowlog/pull/580))
- *(runtime)* a lookup that probes an arrangement with a stream of rows ([#450](https://github.com/flowlog-rs/flowlog/pull/450))

### Fixed

- *(compiler)* name the crate after its build directory too ([#508](https://github.com/flowlog-rs/flowlog/pull/508))
- build a program with no input, or with every output pruned ([#484](https://github.com/flowlog-rs/flowlog/pull/484))
- define integer arithmetic in the runtime, allow type-limit comparisons ([#483](https://github.com/flowlog-rs/flowlog/pull/483))
- *(runtime)* [**breaking**] refuse bad input and return load errors instead of skipping ([#454](https://github.com/flowlog-rs/flowlog/pull/454))
- *(planner)* plan a body without rows against a one-row unit ([#539](https://github.com/flowlog-rs/flowlog/pull/539))
- *(codegen)* spell out a feedback variable's row type ([#506](https://github.com/flowlog-rs/flowlog/pull/506))
- *(codegen)* cast a compound substr index in one pair of parentheses ([#500](https://github.com/flowlog-rs/flowlog/pull/500))
- merge `min<string>` and `max<string>` columns by their text ([#485](https://github.com/flowlog-rs/flowlog/pull/485))
- *(codegen)* test an atom's constants before the rule's comparisons ([#481](https://github.com/flowlog-rs/flowlog/pull/481))
- give a literal in `as()` its target's width ([#487](https://github.com/flowlog-rs/flowlog/pull/487))
- [**breaking**] let an atom read a variable assigned a computed value ([#541](https://github.com/flowlog-rs/flowlog/pull/541))
- *(parser)* reject a rule body with no positive atom or aggregate ([#516](https://github.com/flowlog-rs/flowlog/pull/516))
- *(runtime)* keep `1 ^ e` and `-1 ^ e` exact for a negative exponent ([#480](https://github.com/flowlog-rs/flowlog/pull/480))
- *(parser)* pin literals inside `match` and `contains` operands ([#477](https://github.com/flowlog-rs/flowlog/pull/477))
- *(parser)* check every `as()` operand against its target's root ([#492](https://github.com/flowlog-rs/flowlog/pull/492))
- *(parser)* reject body atoms whose arity disagrees with their .decl ([#452](https://github.com/flowlog-rs/flowlog/pull/452))
- *(planner)* value a lattice relation's input through its merge ([#590](https://github.com/flowlog-rs/flowlog/pull/590))
- *(planner)* record each rule's plan tree after sharing ([#548](https://github.com/flowlog-rs/flowlog/pull/548))
- *(planner)* test a negated atom against the aggregate value it reads ([#540](https://github.com/flowlog-rs/flowlog/pull/540))
- *(planner)* emit a stratum's relations and entered collections in a fixed order ([#510](https://github.com/flowlog-rs/flowlog/pull/510))
- *(planner)* hold a collection only maps read as rows ([#488](https://github.com/flowlog-rs/flowlog/pull/488))
- *(planner)* keep a shared collection keyed while an aggregate reads it ([#479](https://github.com/flowlog-rs/flowlog/pull/479))
- *(profiler)* reject logged operators no plan node claims ([#549](https://github.com/flowlog-rs/flowlog/pull/549))
- *(runtime)* never project the rows a negation removes ([#482](https://github.com/flowlog-rs/flowlog/pull/482))
- *(runtime)* answer mutable aggregates as static ones do ([#587](https://github.com/flowlog-rs/flowlog/pull/587))
- *(deps)* update rust crate rusqlite to 0.43 ([#617](https://github.com/flowlog-rs/flowlog/pull/617))
- *(runtime)* accept aggregate matches arranged by the key alone ([#478](https://github.com/flowlog-rs/flowlog/pull/478))
- *(runtime)* wrap `^` exactly for an exponent past `u32` ([#489](https://github.com/flowlog-rs/flowlog/pull/489))
- *(runtime)* skip keys interned while the output snapshot is built ([#493](https://github.com/flowlog-rs/flowlog/pull/493))
- *(deps)* update rust crate rusqlite to 0.41 ([#461](https://github.com/flowlog-rs/flowlog/pull/461))

### Other

- *(runtime)* [**breaking**] order the weights and read presence as a count of one ([#575](https://github.com/flowlog-rs/flowlog/pull/575))
- *(profiler)* record metrics in flowlog-runtime, not generated code ([#564](https://github.com/flowlog-rs/flowlog/pull/564))
- *(runtime)* [**breaking**] broadcast incremental requests through one runtime type ([#559](https://github.com/flowlog-rs/flowlog/pull/559))
- *(compiler)* drive every incremental worker through one epoch loop ([#557](https://github.com/flowlog-rs/flowlog/pull/557))
- [**breaking**] move the incremental shell into flowlog-runtime ([#556](https://github.com/flowlog-rs/flowlog/pull/556))
- *(compiler)* reach timely through flowlog-runtime's re-exports ([#546](https://github.com/flowlog-rs/flowlog/pull/546))
- *(deps)* [**breaking**] migrate to differential-dataflow 0.26 and timely 0.32 ([#543](https://github.com/flowlog-rs/flowlog/pull/543))
- *(runtime)* [**breaking**] take an aggregate's groups as any arrangement ([#583](https://github.com/flowlog-rs/flowlog/pull/583))
- build each relation binding complete and drop its field order ([#619](https://github.com/flowlog-rs/flowlog/pull/619))
- *(runtime)* fold mutable integer aggregates in and out of one weight per group ([#596](https://github.com/flowlog-rs/flowlog/pull/596))
- *(runtime)* cancel a growing antijoin by its arms' counts ([#599](https://github.com/flowlog-rs/flowlog/pull/599))
- *(runtime)* answer append aggregates from one weight per group ([#578](https://github.com/flowlog-rs/flowlog/pull/578))
- *(runtime)* fold presence aggregates over the arranged matches ([#577](https://github.com/flowlog-rs/flowlog/pull/577))
- *(codegen)* count .printsize batches in place ([#565](https://github.com/flowlog-rs/flowlog/pull/565))
- *(codegen)* count .printsize rows on each worker ([#563](https://github.com/flowlog-rs/flowlog/pull/563))
- *(codegen)* name an arrangement in one place ([#561](https://github.com/flowlog-rs/flowlog/pull/561))
- *(runtime)* use timely's tuple timestamp for LexLoop ([#552](https://github.com/flowlog-rs/flowlog/pull/552))
- *(runtime)* replace lasso with an in-crate string table ([#501](https://github.com/flowlog-rs/flowlog/pull/501))
- *(planner)* generate logical dedup/aggregation on head in planning phase ([#502](https://github.com/flowlog-rs/flowlog/pull/502))
- dual-license under MIT OR Apache-2.0 ([#451](https://github.com/flowlog-rs/flowlog/pull/451))
- *(parser)* [**breaking**] make `_` in a tuple an anonymous variable ([#458](https://github.com/flowlog-rs/flowlog/pull/458))
- *(parser)* [**breaking**] give rule variables a type instead of a String ([#456](https://github.com/flowlog-rs/flowlog/pull/456))
- *(planner)* serve an equal-form member with an identity map ([#622](https://github.com/flowlog-rs/flowlog/pull/622))
- *(runtime)* look up a static antijoin filter instead of cancelling ([#581](https://github.com/flowlog-rs/flowlog/pull/581))
- *(runtime)* multiply row weights with Differential's Multiply ([#606](https://github.com/flowlog-rs/flowlog/pull/606))
- *(runtime)* answer lookups in keyed groups per time, under fuel ([#588](https://github.com/flowlog-rs/flowlog/pull/588))
- *(runtime)* read past batches with differential's batches_through ([#562](https://github.com/flowlog-rs/flowlog/pull/562))
- *(runtime)* name the advancing total clocks once ([#560](https://github.com/flowlog-rs/flowlog/pull/560))
- *(runtime)* pin the profiler's Batch check to arrangement channels ([#553](https://github.com/flowlog-rs/flowlog/pull/553))
- *(runtime)* arrange sets through differential's arrange_core ([#545](https://github.com/flowlog-rs/flowlog/pull/545))
- *(runtime)* guard what the runtime assumes of timely and differential ([#547](https://github.com/flowlog-rs/flowlog/pull/547))
- *(runtime)* commit SQLite output without waiting for the disk ([#519](https://github.com/flowlog-rs/flowlog/pull/519))
- *(runtime)* merge ordered outputs with a loser tree and sort their batches in parallel ([#517](https://github.com/flowlog-rs/flowlog/pull/517))
- *(runtime)* cache interner lookups per thread ([#499](https://github.com/flowlog-rs/flowlog/pull/499))

## [0.8.0](https://github.com/flowlog-rs/flowlog/compare/flowlog-compiler-v0.7.0...flowlog-compiler-v0.8.0) - 2026-10-19

### Added

- *(parser)* [**breaking**] parse a program from a string, and rename parse to parse_file ([#436](https://github.com/flowlog-rs/flowlog/pull/436))
- append relations accept inserts across epochs and never delete ([#407](https://github.com/flowlog-rs/flowlog/pull/407))
- *(runtime)* [**breaking**] a mutable input is a set, not a bag ([#405](https://github.com/flowlog-rs/flowlog/pull/405))
- *(compiler)* [**breaking**] insert and delete replace put and file in the shell ([#403](https://github.com/flowlog-rs/flowlog/pull/403))
- [**breaking**] give every collection the weight of its own mutability ([#393](https://github.com/flowlog-rs/flowlog/pull/393))
- [**breaking**] aggregate expressions and lattice relations ([#431](https://github.com/flowlog-rs/flowlog/pull/431))
- aggregate per rule, so a relation unions its rules' answers ([#427](https://github.com/flowlog-rs/flowlog/pull/427))
- define relation mutability and infer it per stratum ([#385](https://github.com/flowlog-rs/flowlog/pull/385))
- *(parser)* let a component inherit from several parents ([#383](https://github.com/flowlog-rs/flowlog/pull/383))
- bitwise operators and power in arithmetic expressions ([#381](https://github.com/flowlog-rs/flowlog/pull/381))
- *(parser)* hexadecimal literals and native-only `.plan` ([#379](https://github.com/flowlog-rs/flowlog/pull/379))
- *(planner)* give every planned collection a mutability ([#387](https://github.com/flowlog-rs/flowlog/pull/387))

### Fixed

- *(runtime)* [**breaking**] report a no-change epoch's count as zero at its own epoch ([#429](https://github.com/flowlog-rs/flowlog/pull/429))
- *(planner)* keep the copying step of a rule that reads one relation as it is ([#428](https://github.com/flowlog-rs/flowlog/pull/428))
- *(parser)* read a factor's and an aggregate item's prefix once ([#438](https://github.com/flowlog-rs/flowlog/pull/438))
- *(planner)* number a pushdown copy's filter apart from its target ([#437](https://github.com/flowlog-rs/flowlog/pull/437))
- *(planner)* hold a keyed collection no join reads as rows ([#415](https://github.com/flowlog-rs/flowlog/pull/415))
- *(planner)* land a pushdown copy at the top of its target's map chain ([#413](https://github.com/flowlog-rs/flowlog/pull/413))

### Other

- *(deps)* update dependency rustyline to v19 ([#444](https://github.com/flowlog-rs/flowlog/pull/444))
- generate lint-clean code and allow only user-caused lints ([#402](https://github.com/flowlog-rs/flowlog/pull/402))
- *(codegen)* one fragment struct per side, and strata that compose their own head steps ([#401](https://github.com/flowlog-rs/flowlog/pull/401))
- split codegen into its own flowlog-codegen crate ([#398](https://github.com/flowlog-rs/flowlog/pull/398))
- codegen cleanups deferred from the mutability sweep ([#396](https://github.com/flowlog-rs/flowlog/pull/396))
- *(codegen)* merge a lattice relation's union without a dedup ([#433](https://github.com/flowlog-rs/flowlog/pull/433))
- *(codegen)* reuse presence membership for printsize ([#419](https://github.com/flowlog-rs/flowlog/pull/419))
- *(tests)* merge the batch and inc fixture directories ([#394](https://github.com/flowlog-rs/flowlog/pull/394))
- *(runtime)* [**breaking**] name update weights by relation class ([#354](https://github.com/flowlog-rs/flowlog/pull/354))

## [0.7.0](https://github.com/flowlog-rs/flowlog/compare/flowlog-compiler-v0.6.0...flowlog-compiler-v0.7.0) - 2026-09-23

### Added

- *(planner)* share collections across rules by canonical form ([#374](https://github.com/flowlog-rs/flowlog/pull/374))
- *(planner)* describe every collection by a canonical form ([#373](https://github.com/flowlog-rs/flowlog/pull/373))

### Fixed

- *(compiler)* use direct local runtime dependencies for fixtures ([#357](https://github.com/flowlog-rs/flowlog/pull/357))
- *(runtime)* [**breaking**] emit zero for empty global count and sum ([#360](https://github.com/flowlog-rs/flowlog/pull/360))
- *(parser)* accept question mark prefixes in declarations ([#363](https://github.com/flowlog-rs/flowlog/pull/363))
- *(parser)* [**breaking**] avoid recursive backtracking in nested syntax ([#361](https://github.com/flowlog-rs/flowlog/pull/361))
- *(parser)* resolve top-level component-qualified types ([#359](https://github.com/flowlog-rs/flowlog/pull/359))
- *(planner)* merge atoms with equal variable sets before propagation ([#362](https://github.com/flowlog-rs/flowlog/pull/362))
- *(runtime)* [**breaking**] preserve whitespace in text string fields ([#364](https://github.com/flowlog-rs/flowlog/pull/364))

### Other

- [**breaking**] goodbye SIP ([#365](https://github.com/flowlog-rs/flowlog/pull/365))
- unify compiler and library releases with release-plz ([#358](https://github.com/flowlog-rs/flowlog/pull/358))
- *(runtime)* [**breaking**] unify dedup dispatch by diff and timestamp ([#353](https://github.com/flowlog-rs/flowlog/pull/353))
- *(planner)* share the preludes of earlier strata by canonical form ([#377](https://github.com/flowlog-rs/flowlog/pull/377))
- *(planner)* keep one fingerprint per collection and let the form share ([#376](https://github.com/flowlog-rs/flowlog/pull/376))
- *(planner)* fold semijoins once and push original filters down the plan ([#368](https://github.com/flowlog-rs/flowlog/pull/368))

## [0.6.0](https://github.com/flowlog-rs/flowlog/compare/flowlog-compiler-v0.5.0...flowlog-compiler-v0.6.0) - 2026-09-14

### Added

- SQLite input and output for compiled programs (#337).
- Shared Cargo target directories for generated projects (#331).
- Runtime input and output directory overrides (#330).
- Question-mark-prefixed variables (#329).

### Changed

- Generated projects depend on flowlog-runtime 0.4.0.
- Arithmetic evaluates `*`, `/`, and `%` before `+` and `-` (#333).
  For example, `1 + 2 * 3` now yields `7`; write `(1 + 2) * 3` to retain `9`.
- `.printsize` reports on stdout, and `-D -` routes relation output to
  stdout (#309). Scripts consuming output should account for these changes.
- Extended execution modes and loop blocks have been removed (#286).
