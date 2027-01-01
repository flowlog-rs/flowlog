# Mutability: one engine for batch and incremental

Before this work, a program was compiled for one mode. `--mode batch` gave every
collection `Diff = Present` at `Ts = ()`. `--mode inc` gave every collection
`Diff = i32` at `Ts = u32` (`flowlog-codegen/src/ty/`). This note
proposes a third option: each input relation declares how it may change, the
compiler infers a mutability for every derived collection, and each collection
uses the cheapest weight that is still correct for its mutability. Batch mode is the
case where every relation is static, and incremental mode the case where
every relation is mutable.

## Scope

The two endpoints are the old modes. An all-static program keeps the
dataflow `--mode batch` generated. A program whose inputs are all mutable
keeps the dataflow `--mode inc` generated for every collection that reads a
mutable input. A collection that reads none is static, as inference says,
and now costs presence instead of a signed count. The existing suites
verify both endpoints.

Everything this note adds lies between the endpoints, and only that part
needs new verification:

- **Append itself.** The set arrangement; first-occurrence dedup at the
  EDB inputs, rule heads and `LexLoop` loops; the antijoin with presence
  arms and a signed decode; and the signed aggregate.
- **Mutability boundaries.** The static-to-append retype, and the joins of
  static and of append against mutable, both reading presence as `+1`. The
  append one is exact because an append arrangement is a set by
  construction, which discharges the lemma in
  [Presence as `+1` inside the multiply](#presence-as-1-inside-the-multiply).
- **Static collections in a program that is not all static.** The
  [static prelude](#static-prelude) computes them at `()`, as batch mode
  does, and the `u32` scope that reads them enters them.

The efficiency target is set by what a user can do without mixing. A mixed
program is correct only when every input is declared mutable, so the middle
must beat an all-mutable run. It should also approach batch speed on its
static part.

The hard part is deduplication and the other set-semantics obligations. This
note states what each mutability guarantees, where a dedup is required and
why, and what happens at every point where two mutabilities meet. Markers
such as **[E8]** refer to the experiments recorded in [Evidence](#evidence).
Each measurement describes the runtime used for that experiment.

## The three mutabilities

| mutability  | input contract                                   | weight             | clock          |
|-------------|--------------------------------------------------|--------------------|----------------|
| **static**  | complete at the first epoch, then the handle closes | `diff::Static` | minimum time only |
| **append**  | insertions only, at any epoch                    | `diff::Append`     | `u32` epochs   |
| **mutable** | insertions and deletions                         | `diff::Mutable`    | `u32` epochs   |

The mutabilities are ordered `static < append < mutable`: each admits every
update history of the one below it. The driver enforces each contract
(`flowlog-runtime/src/txn.rs`). Every mutability keeps inserts idempotent, as
today.

- **Static:** any operation after the first commit is an error.
- **Append:** the shell refuses `delete` (`RuntimeError::AppendRelation`);
  a repeated insert changes nothing (first occurrence).
- **Mutable:** the input is a set. A row is present after an epoch whose
  insertions of it outnumber its deletions, absent after one where
  deletions outnumber insertions, and unchanged by one where they balance;
  one deletion removes a row however often it was inserted
  (`operators::input_dedup`, whose arrangement holds the membership).

The static contract is load-bearing, not advisory. Negation and aggregation
over a static relation are correct only because that relation cannot change
after its first epoch (see [Negation](#negation) and [Aggregation](#aggregation)).

## What each mutability guarantees

The **snapshot** of a collection at epoch `e` is its accumulation at `e`. The
engine is correct if every snapshot equals the Datalog fixpoint over the input
snapshots at `e`. Each mutability keeps its own invariant:

- **Static.** Every update is at the minimum outer time. Inside a loop, every
  update is at `(t0, i)`, so these times form a total order by `i`.
- **Append: monotone presence.** A datum `d` is *announced* at a set of times
  `A(d)`. It is a member at `t` iff some `a` in `A(d)` satisfies `a <= t`, so
  membership never shrinks. After a dedup at a total clock, `|A(d)| <= 1`.
  After a dedup at the partial clock `Product<u32, u16>`, `A(d)` is an
  antichain of minimal times.
- **Mutable.** Accumulated counts are `>= 0` at every time. After a dedup
  they are `0` or `1`.

Monotone presence is what makes a presence weight sound at advancing epochs.
Presence has no inverse, so it can represent a collection only when every
membership, once true, stays true.

## Mutability inference

A collection's mutability is computed from its inputs, then fixed. The rules are
applied to the rule graph, and each SCC is solved to a fixpoint.

| construct                             | result mutability                             |
|---------------------------------------|-----------------------------------------------|
| join, union, map, filter, projection  | the most mutable input                        |
| `S, !F` (negation)                    | `mut(S)` if `F` is static, else **mutable**   |
| aggregate over `R`                    | `static` if `R` is static, else **mutable**   |
| recursive SCC                         | the most mutable among members and inputs     |
| `.fact`                               | static                                        |
| hybrid relation (`.input` and a head) | the more mutable of declared and derived      |
| semilattice or choice relation        | an aggregate over its loaded and derived rows |

Positive constructs are monotone, so their mutability is the upper bound of their
inputs. This includes semijoins, whether written or introduced by the
planner. Negation is antitone in `F`, so it does not take the upper bound. A
filter that can grow removes rows that were already emitted, so the output
jumps straight to mutable; append is never a possible result. This holds even
when `S` is static:

| `S` \ `F`   | static  | append  | mutable |
|-------------|---------|---------|---------|
| **static**  | static  | mutable | mutable |
| **append**  | append  | mutable | mutable |
| **mutable** | mutable | mutable | mutable |

"`F` is static" includes a derived static relation. A relation derived only
from static inputs has every update at `t0`, and `leave` maps `(t0, i)` back
to `t0`. So a derived static relation satisfies the filter contract as well
as an EDB does. A mutable antijoin output still keeps presence arms when
neither input is mutable (see [Negation](#negation)). Only the decode is
signed.

Negation and aggregation are the only constructs that widen a mutability beyond
its inputs. Both make results that are not monotone in their inputs, so the
results need retractions. Mutable absorbs everything downstream: one antijoin
with an append filter makes every consumer mutable, and an SCC mutable if
the antijoin feeds that SCC. Inference therefore runs on planned collections,
not source rules, so that joins and antijoins introduced by the planner are
classified too. A collection's mutability is determined by its canonical form:
the form names the positive inputs `A` separately from the negated ones `N`.
The mutability is therefore the upper bound over `A` if every relation in `N` is
static, and mutable otherwise. So sharing by canonical form never merges two
mutabilities.

## Sharing collections by canonical form

The planner shares collections by canonical form: `merge_equal` merges
collections with equal forms, and `cover_bodies` serves one collection from
another with the same body. Across strata, a stratum reuses the
*preludes* of the strata before it. A collection's mutability is not part of
either key. This section proves it does not need to be: collections with
equal forms, or with the same body, always have the same mutability, in any
two strata. Unlike the rows (see "Scope" in `canonical-form.md`), this holds
without any assumption that the two collections see the same database.

### Notation

- `M = {static < mutable}`, a total order; `max` over the empty set is
  `static`.
- A rule `r` has a head relation `h(r)`, positive body relations `P(r)`,
  and negated body relations `N(r)`. It *reads* `P(r)` and `N(r)`.
  - A body without a positive atom or an aggregate reads the unit in their
    place (`FlowLogRule::to_unit_reading`). Below, the unit is in `P(r)`
    of such a rule and counts as an EDB that declares `static` and no
    rule produces. The stratifier leaves it out of `P(r)`, which changes
    no `beta`: the unit is `static`, as is `max` over the empty set.
- `decl(X)` is the mutability an EDB `X` declares, `static` by default.
- `beta(p, n)` is `derived_mutability` (`flowlog-planner/src/stratifier/
  core.rs`) over the multisets `p` of positive and `n` of negated values:

  ```text
  beta(p, n) = mutable        if some value in n is mutable
             = max(p)         otherwise
  ```

  It depends only on the values in `p` and `n`.
- The strata are `S_1 .. S_s` in evaluation order, and `sigma(r)` is the
  index of the stratum holding rule `r`.
- `last(X)` is the largest `sigma(r)` over the rules `r` with `h(r) = X`,
  or `0` when no rule produces `X`.

### The assignment

`assign_mutabilities` computes, for `k = 1 .. s`, a map `L_k` from
relations to `M`, starting from `L_0 = decl` on the EDBs:

1. For each head `X` of `S_k`, `H_k(X)` is the least fixpoint of

   ```text
   H_k(X) = max( L_{k-1}(X) if defined, else static,
                 max over r in S_k with h(r) = X of
                   beta(v(P(r)), v(N(r))) )
   ```

   where `v(Y) = H_k(Y)` for a head `Y` of `S_k`, else `L_{k-1}(Y)`.
2. `L_k` is `L_{k-1}` with `H_k` written over it.
3. The stratum's map is `mu_k(X) = L_k(X)` for every relation `X` that
   `S_k` reads or produces. For a head this is `H_k(X)`.

`final(X) = L_s(X)`.

### Assumptions

These are facts about the code, and the proof uses each one.

- **(A1) Every producer is a dependency.** Rule `r` depends on every rule
  `r'` with `h(r')` in `P(r)` or `N(r)`: `DependencyGraph::from_rules`
  adds an edge to each rule of `head_to_rule_map[X]` for each body atom
  `X`.
- **(A2) Dependencies come first.** If `r` depends on `r'`, then
  `sigma(r') <= sigma(r)`, and `sigma(r') = sigma(r)` only when that
  stratum is recursive.
  - `merge_strata` emits a component only after every component it
    depends on (`has_pending_dependency`).
  - A component that depends on itself is recursive by definition
    (`compute_sccs`: several rules, or one rule depending on itself).
  - A non-recursive stratum joins components without pending dependencies,
    so its rules depend only on earlier strata.
- **(A3) A form names only what its rule reads.** For a collection
  materialized from rule `r`, `atoms(F)` is contained in `P(r)` and
  `negated(F)` in `N(r)`.
  - `Transformation::input` builds `CanonicalForm::relation(name)` only for
    an input the rule does not produce itself, which is a relation read
    directly.
  - `CanonicalForm::derive` builds a form's lists only from its inputs'
    lists:
    - a join concatenates both sides' `atoms` and `negated`;
    - an antijoin requires its filter side to read exactly one relation
      without negation, and moves that relation into `negated`;
    - relabeling and dropping duplicate reads reorder entries or remove
      repeats.

    So no step adds a relation name.
  - `canonical-form.md` states and mechanically corroborates this: "the
    relations a form names are exactly the source relations the plan graph
    reaches".
- **(A4) Collections are valued step by step.** `Transformation::input`
  and `Transformation::from_info` give each collection `C` of a rule in
  `S_k` its mutability `m(C)`, and nothing else sets it:
  - a relation `X` read directly gets `mu_k(X)` (`Stratum::mutabilities`,
    to which `StratumPlanner::from_stratum` adds the unit);
  - an input the rule produced earlier keeps its producer's value;
  - a unary step's output gets its input's value;
  - a join's output gets `beta([m(left), m(right)], [])`;
  - an antijoin's output gets `beta([m(source)], [m(filter)])`, where
    the filter is the left input;
  - a semilattice relation gets `aggregate_mutability` of the value its
    rules derive, as the merge of their rows.

### Lemma 1 (producers precede readers)

If `S_k` reads `X`, then `last(X) <= k`.

*Proof.* Let `r` in `S_k` read `X`, and let `r'` be any rule with
`h(r') = X`. By (A1), `r` depends on `r'`. By (A2),
`sigma(r') <= sigma(r) = k`. QED

### Lemma 2 (a value stops changing after its last producer)

For `last(X) <= j <= j'`, `L_j(X) = L_{j'}(X)`.

*Proof.* Step 2 changes `L` at `X` only in a stratum whose heads include
`X`, and no such stratum comes after `last(X)`. QED

### Lemma 3 (a stratum reads final values)

If `S_k` reads `X`, then `mu_k(X) = final(X)`.

*Proof.* By step 3, `mu_k(X) = L_k(X)`. By Lemma 1, `last(X) <= k`.
By Lemma 2, `L_k(X) = L_s(X)`, which is `final(X)`. QED

This covers the relation a recursive stratum completes: `S_k` then both
reads and produces `X`, `last(X) = k`, and `mu_k(X) = H_k(X) = final(X)`.

### Lemma 4 (mutability is a function of the form)

For a collection `C` planned in any stratum `S_k`,

```text
m(C) = Phi(F(C)),   where   Phi(F) = beta(final(atoms(F)), final(negated(F)))
```

`Phi` is a device of the proof: the code never computes it.

*Proof.* Take the rule `r` in `S_k` that materializes `C`, and induct over
the order in which `r`'s steps are materialized, case by case on (A4).

- **A relation `X` read directly.** Its form is `CanonicalForm::relation`,
  with `atoms = [X]` and nothing negated, so `Phi(F) = final(X)`. By (A4)
  `m(C) = mu_k(X)`. The rule reads `X`, so by Lemma 3 `mu_k(X) = final(X)`.
- **An input produced earlier.** It carries its producer's form and value,
  and the induction hypothesis holds for the producer.
- **A unary step.** Its form has the input's `atoms` and `negated`, up to
  order and repeats (A3). `Phi` depends only on the set of values in
  each list, so `Phi` is the input's, which is `m(C)` by (A4).
- **A join.** Its lists are the concatenation of the two inputs' lists
  (A3). If either side negates a relation that is not static, both `beta`
  over the union and the larger of the two sides' values are `mutable`.
  Otherwise each side's `Phi` is its positive maximum, and the maximum
  over the union is the larger of the two. So
  `Phi(F) = max(Phi(F_left), Phi(F_right))`, which is
  `beta([m(left), m(right)], [])` by the induction hypothesis.
- **An antijoin.** Its `atoms` are the source's, and its `negated` are the
  source's plus the filter side's one relation `f` (A3). The filter side
  reads only `f`, so `Phi(F_filter) = final(f)`. If `final(f)` is not
  static, `Phi(F)` is `mutable`; otherwise `Phi(F)` is the source's `Phi`.
  So `Phi(F) = beta([Phi(F_source)], [final(f)])`, which is
  `beta([m(source)], [m(filter)])` by the induction hypothesis.

A prelude reused in a later stratum was materialized, and so valued, in the
stratum that planned it, and the same argument applies there. QED

The join and antijoin cases use only how `beta` is defined, so they hold
for any totally ordered set of mutabilities that keeps that definition.

### Theorem (sharing preserves mutability)

For any collections `C1` and `C2`, in any strata:

- if `F(C1) = F(C2)`, then `m(C1) = m(C2)`;
- if `F(C1)` and `F(C2)` have the same body (`CanonicalForm::same_body`),
  then `m(C1) = m(C2)`.

*Proof.* By Lemma 4, `m(Ci) = Phi(F(Ci))`. `Phi` reads only a form's
`atoms` and `negated`, and `final` is one map for the whole program. Equal
forms, and forms with the same body, agree on both lists. QED

### Consequences

- **Sharing needs no mutability in its key.** `merge_equal` keys on the
  form and the need to arrange, and `cover_bodies` requires the same body.
  By the theorem, neither can replace a collection with one of a different
  mutability, and adding mutability to either key would change nothing.
- **It holds where the rows need (P4).** `canonical-form.md` limits sharing
  *rows* to one stratum and the preludes of earlier ones. Its Dyck example
  arranges `dyck` in the stratum that completes it (a feedback variable,
  still growing) and again in a later stratum, with equal forms and
  different rows. Their mutabilities still agree: both equal
  `final(dyck)`, by Lemma 3.
- **A split relation cannot differ between strata.** Let `R` have a static
  partial result in `S_1` and be completed as mutable in a later
  recursive stratum. No form in `S_1` names `R`, because `S_1` does not
  read `R`: a rule reading `R` would depend on itself (A1) and be
  recursive (A2). The rule's own output there has a form over its inputs.
  Every form that names `R` is planned in a stratum that reads `R`, where
  `R` has its final value.
  `split_relation_collections_agree_across_strata` checks this on a plan.

### What would break it

Each of these changes falsifies one assumption, and so the theorem:

- A dependency graph that skipped some producer of a body relation (A1).
- A stratum order that let a reader run before a producer outside its SCC
  (A2).
- A form naming a relation its rule does not read, for example by
  inlining another relation's definition into it (A3).
- A collection whose mutability comes from anything but the propagation
  in (A4), such as a per-collection override (A4).
- A step whose propagation disagrees with how `derive` builds its lists:
  a new transformation kind, or a change to `beta` that makes a join's
  value differ from `beta` over the union of its inputs' lists (Lemma 4).

## Dedup: what it is for

With a signed weight, dedup is what makes a collection a set. With a presence
weight, membership is already correct without a dedup: presence is
idempotent at one time, and membership at later times is the OR over
announcements. So a presence dedup serves only three separate purposes, and
a planner can check each one on its own.

1. **Termination.** A loop's feedback must drop facts it has already
   announced. Otherwise every iteration announces them again and the loop
   never converges. **Required in every loop.**
2. **Exact multiplicity for consumers that count announcements.** These are:
   - `count`, `sum` and `mean`, which lift each announcement to one
     contribution;
   - every signed multiply, that is, a join with an `i32` side (see
     [Presence as `+1` inside the multiply](#presence-as-1-inside-the-multiply));
   - output change reporting.

   **Required before these consumers.** `min` and `max` are idempotent and
   need no dedup.
3. **Work.** Duplicate announcements do redundant work downstream. This is
   optional, and it trades trace memory for less join work.

For presence weights, consolidation at `()` handles all repeats at one
time. On an advancing total clock, `operators::dedup` uses `arrange_set`
to keep only the first occurrence of each row. It filters merged updates
against the trace before building the next batch. This applies to append
inputs and rule heads at `u32` as well as to loop feedback.

Where each dedup is required:

| site                        | static                | append                                    | mutable                   |
|-----------------------------|-----------------------|-------------------------------------------|---------------------------|
| EDB input                   | consolidate (no trace) | first occurrence at `u32` **[E1]**       | membership latch (`operators::input_dedup`) |
| rule head (union of rules)  | consolidate           | first occurrence (purposes 2 and 3)       | `threshold_total`         |
| before `min` / `max`        | skip                  | skip **[E4]**                             | skip                      |
| before `count`/`sum`/`mean` | required              | required **[E4]**                         | skip, `reduce` ignores multiplicity |
| loop feedback               | `arrange_set` in a `OnceLoop` | `arrange_set` in a `LexLoop` | `threshold` |
| after `leave`               | none                  | none with a `LexLoop` **[E8]**; first occurrence at `u32` if a `Product` loop is used **[E2, E6, E7]** | none |
| presence side of a signed join | none (one announcement) | none: the arrangement is a set (`operators::arrange`) **[E7]** | not applicable |

Two rows need explanation.

### After `leave`

This subsection applies only to presence collections in `Product<u32, u16>`
loops. The design avoids that case with a
[lexicographic loop](#loop-time-for-presence-sccs). It is kept because it
explains why a partial clock breaks presence.

In a loop, `Product<u32, u16>` is a partial order. When a later epoch derives
a fact in fewer iterations, `first_occurrences` announces it again at an
incomparable time. It must: the fact is present at `(1, 1)`, and `(0, 4)`
does not cover that time. For example, reach `5` over `1->2->3->4->5` at
epoch 0 is announced at `(0, 4)`. Adding `1->5` at epoch 1 announces it again
at `(1, 1)` **[E2]**.

`leave` maps these times to epochs `0` and `1`. The membership is still
correct, but the fact is now announced twice. A downstream `count` counts it
twice, and a signed join reads it as `2`. The output reports an insert
that already happened. Signed recursion has no such problem: `threshold`
corrects the overlap inside the loop.

The fix is a first-occurrence dedup at the outer clock after `leave`. In the
randomized test, running without it announced 2984 facts a second time and
made 782 epoch snapshots of `count` wrong; with it both numbers were 0
**[E6]**.

In the [historical TC measurements](#historical-tc-measurements), the
extra trace for dedup after `leave` in the `Product` loop added 9% to
execution time and 47% to peak RSS. So insert it only when the leaving
collection reaches a purpose-2 consumer. A presence-only join followed by
a head dedup already absorbs the repeats. A join against an `i32` side
needs each announcement to count exactly once, as the next section
explains.

### Presence as `+1` inside the multiply

A mixed join needs no lift operator and no second arrangement. The join
reads presence as `+1` inside its multiply: a presence weight multiplies as
one under Differential's `Multiply`, so the signed side passes unchanged.
The presence arrangement stays shared with presence consumers. The price is
a precondition, which this section states and proves.

**Bilinearity.** Accumulate every update at times `<= t`. For a join, the
output's accumulation at `t` equals the left side's accumulation times the
right side's accumulation. This holds because `t1 v t2 <= t` exactly when
`t1 <= t` and `t2 <= t`. Read presence through `phi(Append) = 1`, and let
`n(d, t)` be the number of entries for datum `d` at or before `t`. The output
weight is then `c(t) * n(t)`, where `c(t) >= 0` is the signed side's
accumulated count.

This needs no exact `n`. Every signed consumer tests only positivity: the
`i32` threshold and an `i32` reduce, which reads distinct values. So it
would suffice that `n(t) >= 1` exactly when `d` is present.

**The catch: `phi` is not a homomorphism.** `Append + Append = Append`, but
`1 + 1 = 2`. The join reads `n` from a trace, and trace compaction may
consolidate two entries of the same datum into one. This happens once the
compaction frontier makes their times equal. Output emitted before the merge
used `n = 2`; output emitted after the merge uses `n = 1`. The two stop
cancelling.

Here is the case, reproduced deterministically in **[E7]**:

- `R(5)` is announced at epochs 0 and 1 (a `leave` without a dedup).
- `M(5)` is inserted at epoch 0, so the join emits `+1@0` and `+1@1`.
- By epoch 3, compaction has merged the two `R(5)` entries.
- Deleting `M(5)` then emits only `-1`, and `Q(5)` stays present forever.

**Lemma.** The multiply is exact if no consolidation ever merges two entries
of the same datum in the presence operand's trace. Either of these
conditions suffices:

1. **Total clock, deduped.** A first-occurrence dedup at a total clock
   leaves one entry per datum (`|A(d)| <= 1`), so there is nothing to merge.
   This covers EDB inputs, rule heads, and a leaving collection deduped at
   the outer clock.
2. **Inside the loop that produced the antichain, while the input is open.**
   The elements of an antichain `A(d)` have pairwise distinct inner
   coordinates, because a later outer time must have a smaller inner time.
   The scope's frontier contains `(e + 1, 0)` for the next open epoch `e + 1`.
   Advancing by a frontier that contains an element with inner coordinate
   `0` leaves every inner coordinate unchanged. So compaction can merge outer
   coordinates, never inner ones, and the antichain elements stay distinct.
   After the inputs close, no signed updates arrive, so later merges cannot
   unbalance anything.

Any other presence collection can carry repeats across outer epochs. That
includes a `leave` without a dedup, and an intermediate result inside a rule
body, such as `E join E` computed before `M` joins in. In **[E7]**, each of
these shapes fails on 73 to 528 epoch snapshots when the join reads an
arrangement holding the repeats, and on none when it holds each datum once.

`operators::arrange` and `operators::arrange_self` keep `|A(d)| <= 1` for
append collections by using `arrange_set`. Before a batch is built, the
`SetRewrite` implementation shared by both `diff::Presence` weights
(`Static` and `Append`) drops pairs already in the trace or announced
earlier in the same chain. The signed input's membership latch uses
`arrange_set` with its own rewrite.

The trace and the batch stream agree, so the arrangement is the operator's
only state. Condition 1 holds for every arranged append collection wherever
it sits. The dedups in the table above still serve purposes 1 to 3. The
multiply needs no additional dedup.

The same holds for the mixed antijoin in [Negation](#negation): its `+1` and
`-1` arms read set arrangements, so a bare `S join F` emits exactly one `-1`
per blocked pair.

## Where mutabilities meet

| boundary              | conversion                                                             |
|-----------------------|------------------------------------------------------------------------|
| static to append      | retype only: a complete set at `t0` is a valid monotone-presence history |
| static and mutable    | none: `operators::join` joins the two arrangements directly, at the larger weight (`Multiply`) **[E5]** |
| static into a mutable union | lift: each static row becomes a count of one; the union's dedup clamps repeats |
| append into a mutable union | lift, as a static part                                                |
| append to mutable     | none: presence reads as `+1` inside the multiply, exact because the append arrangement is a set (`operators::arrange`) **[E7]** |
| mutable to narrower   | never: inference guarantees no narrower collection consumes a mutable one |

Operators dispatch on the weight, so each presence mutability needs its
own local weight type: `diff::Static` and `diff::Append`, both in
`flowlog_runtime::diff`. Each weight implements Differential's `Multiply`,
under which presence multiplies as one and a product takes the larger
weight, `diff::Static` below `diff::Append` below `diff::Mutable`: a join
weighs its output at the larger of its sides' weights, with the product of
their counts. With these types and the set arrangement, one arrangement of
an append relation serves presence and signed consumers alike.

The alternatives were measured on five join shapes at 1 to 16 workers and
up to 2M nodes. A lifted copy arranged at `diff::Mutable` costs 13 to 26%
memory where a presence reader shares the arrangement; a dedup before the
join costs 22 to 26% on intermediates; pinning logical compaction changes
nothing, because differential's join accumulates a key's history before it
multiplies. The set arrangement costs no memory and roughly neutral time.

## Negation

`A(x, y) :- S(x, y), !F(x)` keeps the rows of `S` whose key is not in `F`
(`operators::antijoin`). The filter's weight picks the strategy
(`AntijoinStrategy` in `join.rs`): a static filter is looked up
(`lookup_absent` in `lookup/absent.rs`), a filter that grows is cancelled, as
`+S - (S join F)` clamped. The strategy's `Output` is the output column:

| `F`               | `S` | output                                          |
|-------------------|-----|-------------------------------------------------|
| static            | any | the source's: a lookup **[E3]**                 |
| append or mutable | any | **mutable**: counted arms, `i32` dedup **[E3]** |

The lookup keeps a source row at time `t`, at its own time and weight, iff
the filter lacks its key at every time up to `t`. A row whose key is there
is dropped at once; any other waits until the filter's frontier passes `t`.
A static filter is complete at its scope's minimum time `t0`, so rows wait
only for it to load. For example, with `F = {1}` and
`S = {(1, a), (2, b)} | {(1, c), (3, d)}`:

- epoch 0 emits `(2, b)`, and epoch 1 emits `(3, d)`;
- `(1, a)` and `(1, c)` find `1`, and are dropped.

Dropping rows by key is linear in `S`, so the lookup is exact at every
source weight: a `diff::Mutable` count of `+2` passes as `+2`, and a
retraction as `-1`. It is one operator, with no join and no dedup trace.

Only negation through recursion gives a static filter keys after `t0`, fed
by the loop's own output. Every head of a recursive stratum has one
mutability, so the rule negating that filter has a static head and a
static source: a signed source only ever meets a complete filter. Rows
settle one by one as the frontier passes them, so the loop still advances.
A key the filter gains at iteration `i` blocks the rows from `i` on and
retracts none emitted before.

When an append or mutable filter grows, a new key blocks rows already
emitted. For example, adding `F(2)` at epoch 1 must retract `(2, b)` from
epoch 0. A presence output cannot represent that retraction, so its
snapshot keeps `(2, b)`. **[E3]** shows the wrong snapshot.

The arms need no signed input. Each arm maps its updates to their counts
(`Weight::count`, which is one for a presence weight): the source arm adds
each pair at its count, the matched arm subtracts each match at its count.
An `i32` dedup of the two then gives an exact retracting output: `(2, b)`
gets `+1` at epoch 0 and `-1` at epoch 1. The arrangements keep their
weights. Only the concatenated difference is signed. The matched arm is the
plain `operators::join` of the two arrangements, carrying the product of their
weights (`Multiply`).

The dedup decides each pair by the sign of its sum, so no arm is deduped
on its own:

| source count `s` | filter count `f` | sum `s - s * f` | pair    |
|------------------|------------------|-----------------|---------|
| 1 or 2           | 0                | 1 or 2          | kept    |
| 1                | 1 or 2           | 0 or -1         | dropped |
| 2                | 1 or 2           | 0 or -2         | dropped |

The sum is positive exactly when `s > 0` and `f = 0`, since no FlowLog
collection accumulates a negative count.

A presence arm is exactly one update per pair because its arrangement is a
set: a static one lives at its scope's minimum time, an append one is
arranged by `operators::arrange`. So a filter key arriving after compaction
meets each blocked pair once, and the count of one is exact.

## Aggregation

| input     | strategy                                                                         |
|-----------|----------------------------------------------------------------------------------|
| static    | today's batch accumulator path: fold, `threshold_semigroup`, lower               |
| append    | fold, then `replace`: a reduce over each key's accumulated weight; output is mutable **[E4]** |
| mutable   | today's `reduce_abelian`                                                         |
| append, in a loop | never: an aggregate over append rows is mutable by inference, and so is its loop |

The presence reduce over advancing epochs emits each new answer but never
retracts the old one. So a count that grows `2 -> 3 -> 4` leaves all three
rows live **[E4]**. The raw answer stream is correct; only its reading as a
set is wrong. A group that only grows still changes its answer, so the
answers are signed and each retracts the one before. Append has its own
accumulation for that: the presence fold turns each new match into its
group's weight once, and `replace` arranges the weights by key and
answers each key's sum through `reduce_abelian`, as differential's
`count_core` does. Compaction merges historical weights; a commit reads
the remaining weights of a changed group instead of every input row.
The compaction and floating-point contracts are described in
[Aggregate expressions](aggregation/aggregate.md#planner-aggregate). An earlier
alternative, the presence reduce followed by a *supersede* that keeps the
last answer per key and emits
`(old, -1), (new, +1)`, matched `reduce_abelian` on every snapshot of
**[E4]** and **[E6]** and was measured equal, so it was dropped.

The input still needs a first-occurrence dedup for `count`, `sum` and `mean`.
Without it, re-inserting `(1, 30)` counts it again, giving 5 instead of 4
**[E4]**. The fold is that dedup: it contributes a match only at the
first time the arrangement holds it.

Recursive aggregates over append input, such as SSSP with an in-loop `min`,
make the SCC mutable. A presence reduce over a partial clock is future work.
Timely implements `TotalOrder` for `Product` only when the outer time is
`Empty` (`timely/src/order.rs:158`). Static loops at `Product<(), u16>`
can therefore use `threshold_semigroup` to settle aggregate weights.
Mutable loops at `Product<u32, u16>` lack that total order.

### Choice

A choice domain keeps one row per key, its least candidate
([Choice domains](aggregation/choice.md)), and answers as a semilattice
does:

| rows | strategy | answers |
|---|---|---|
| static | lift, `settle`, lower: a key is answered once, at its first time | static |
| append | lift, then `replace`: each key's least candidate so far | mutable |
| mutable | arrange by key, reduce to the least current candidate | mutable |
| append or mutable, in a loop | at an `EpochLoop`: dedup the candidates, stamp each with its round, then arrange by key and reduce to the least `(round, candidate)` | mutable |

A lesser candidate can arrive in a later epoch, so an append choice
retracts the one before, as an append `min` does. A static loop runs at a
totally ordered time (below), so a key has a first round with a
candidate, and the choice made there stands. A choice makes its loop
mutable, so over append or mutable input it runs at an `EpochLoop`,
whose times are not totally ordered and so cannot settle; the runtime's
`ChoiceClock` puts each candidate's round into the data instead. Why the
round, not only the value, decides is in
[Choice domains](aggregation/choice.md).

## Loop time for presence SCCs

Batch loops run at `Product<(), u16>`. Timely makes that type `TotalOrder`
because `()` is `Empty`. At `Ts = u32`, `iterative` gives
`Product<u32, u16>`, which is only a partial order. That rules out
`arrange_set` for presence dedup, `threshold_semigroup`, the presence reduce,
and `operators::semilattice_leave`. The bound is on the timestamp, so a new
diff type cannot fix this. `diff::Static` (PR #354) is still needed for the
signed multiply and dispatch, but it does not unlock these operators.

**Append SCCs therefore loop in a scope with a lexicographic timestamp, the
pair `LexLoop = (u32, u16)`.** This is
`scope.scoped::<LexLoop>`. Timely orders a tuple lexicographically, where
it orders a `Product` by each coordinate, and gives it `Refines<u32>` and
`TotalOrder`; differential's tuple `Lattice` joins two times to the later
one and meets them at the earlier. Mutable SCCs keep `Product<u32, u16>`.
A static SCC needs no epoch: in every engine it loops in the
[static prelude](#static-prelude) at `Product<(), u16>`, which is already
total.

Nothing here assumes the epochs are processed in order: each time's result
is a function of the inputs at times at or before it, so a transaction may
write to any epoch its input has not advanced past. A write below that
frontier, to an epoch already final, needs a partially ordered outer time
(event time and system time). That would rework every operator relying on
a total outer order, the signed ones included, not only `LexLoop`.

**Soundness.** Under lexicographic order, iteration `i` of epoch `e`
accumulates every update of every earlier epoch. So each epoch's fixpoint
iteration resumes from the previous epoch's fixpoint. For a monotone
operator `f_e`, whose inputs only grow, this is correct:

- `lfp(f_(e-1))` is contained in `lfp(f_e)`, and it is a post-fixpoint of
  `f_e`.
- So the inflationary iteration that starts there converges to `lfp(f_e)`.

This is semi-naive evaluation continued across epochs. It is wrong under
deletions, where the classic failure is facts that support each other in a
cycle. That is why the order is reserved for presence SCCs, which inference
guarantees are monotone.

What it buys:

- **One announcement per datum.** The first occurrence covers all later
  times. Mapping `(e, i)` to `e` with `leave` preserves that guarantee, so
  the output meets condition 1 of the multiply lemma without another dedup.
  The **[E8]** experiment observed zero repeat announcements over 200 seeds.
- **The batch operators apply unchanged.** Presence dedup uses
  `arrange_set` in both `OnceLoop` and `LexLoop`. In-loop semilattices use
  the presence reduce and `operators::semilattice_leave`.
  A static SCC with `min` compiles and runs as in batch mode.

The [historical TC measurements](#historical-tc-measurements) for **[E8]**
used `threshold_semigroup` for dedup in `LexLoop`. On static data that
configuration took about 1.7 times as long as the batch run at `Ts = ()`.
Each update carried an 8-byte timestamp instead of 2 bytes. The
[static prelude](#static-prelude) now runs static loops at `OnceLoop`.

## A loop's last iteration

A loop counts its iterations in a `u16`. A recursion that still changes in
the counter's last value has no next iteration to reach, so the loop stops
short of its fixpoint. Differential's variable drops that change without a
word: a static or mutable loop ends with a truncated result and a clean
exit, and an append loop truncates its epoch, then makes timely panic once
a later epoch has work for it **[E10]**. FlowLog's loops use
`operators::Variable` instead, which stops each loop at a recursion limit,
and never in silence.

- **The limit.** A `RecursionLimit` of `N` runs iterations `0` to `N - 1`,
  the first of which applies the base rules, so a loop returns what `N`
  iterations derive, as under Materialize's `ERROR AT RECURSION LIMIT` and
  `RETURN AT RECURSION LIMIT`. The default, `RecursionLimit::MAX`, is
  65,535 iterations. An executable takes `--error-at-recursion-limit N` or
  `--return-at-recursion-limit N`; a library engine, `with_recursion_limit`.
- **The last a loop can count.** A loop stops earlier than its limit if
  its counter runs out first: at its `time::last_iteration`, which keeps
  one iteration below `u16::MAX` in reserve for each of the loop's
  variables, so 65534 for a loop of one relation, the default limit's
  last. `Loops::last_iteration` takes the earlier of the two.
- **At the limit.** The variable drops a row still changing in the last
  iteration, and reports its relation to the dataflow's `Loops`, once per
  worker. Under `error_at`, the default, that fails the run with "recursion
  through `R` did not reach a fixpoint within the recursion limit of `N`
  iterations". Under `return_at`, the run goes on with what `N` iterations
  derived, and warns "recursion through `R` stopped at the recursion limit
  of `N` iterations, before reaching a fixpoint: results may be incomplete
  or wrong" **[E11]**. A warning names each relation still changing; the
  loop's other relations, and every rule that reads the loop, may miss
  rows as well. They may also be wrong: a semilattice value stops short of its
  bound, and a negation keeps the rows a missing row would have removed.
- **Conservative.** Only the next iteration would tell whether the last
  change was the loop's final one, so a loop that converges in exactly `N`
  iterations reports too.
- **Sticky.** A warned relation stays warned for the rest of the session. A
  static or append loop never derives the rows it missed, so every later
  epoch lacks them too. A mutable loop recomputes each epoch, and stays
  warned even once an epoch needs fewer iterations: its corrections in the
  last iteration look like changes, and telling them apart would take the
  dropped updates, accumulated across epochs.
- **Why a reserve.** A feedback edge advances a time by one iteration, so
  it must take every time a loop holds somewhere. Past the top, a
  `LexLoop`'s summary breaks the order of times that timely's progress
  tracking needs: it takes `(e, MAX)` nowhere, yet the later `(e + 1, 0)`
  to `(e + 1, 1)`. An operator past that edge then sees no time left and
  shuts down with the next epoch still to come. That is the append panic
  above.
- **Why one per variable.** A time reaches the loop's other operators
  across as many feedback edges as lie between them, up to one per
  variable, and each of those times must exist. In a cycle `A`, `B`, `C`
  with one iteration in reserve, a time of `B` in the last iteration
  reaches `A` across two edges, that is nowhere: the same panic, and a
  probe on `A` that passes before `B` has recorded its failure **[E10]**.
- **No time reaches the top.** The variable drops a row in the last
  iteration. A message stamped there leaves under its other rows' own
  times: rows of a later epoch in a `LexLoop`, or rows above another
  element of a `Product` stamp.
- **Every worker learns of it.** The worker that drops a row reports it
  before it releases that row's time, and the time reaches every probe
  through the feedback edge. So a worker's step loop ends, whether its
  probe passed the epoch or its dataflow drained, only after every report.
  After a failure, the session ends with the epoch, whose results no
  frontend reads; a warning is ready beside the epoch's results.
- **One process.** `Loops`, like `Failure`, shares its reports through
  memory, which reaches the workers of one process: the only way FlowLog
  runs today.
- **What a user sees.** A compiled program prints the error and exits 1,
  or prints each warning on stderr, after the outputs it qualifies. An
  incremental one keeps the outputs of earlier epochs; a failed epoch
  writes none, and every epoch from a warned one on repeats the warning. A
  library engine returns the error, from `run` or from `commit`, or the
  warnings in its results' `warnings`. An incremental engine stays failed,
  so every later commit returns the error alike.

## Static prelude

A static collection never changes, so every engine computes it once, at
`time::Once = ()`. An incremental engine nests the non-static part in a
scope at `time::Epoch = u32`:

```text
worker.dataflow::<Once>        static inputs, then every static step;
 |                             loops at OnceLoop; the static outputs,
 |                             probed by `once_probe`
 |
 +- scope.scoped::<Epoch>      the static bindings read here, entered;
                               the non-static inputs, then every step
                               that reads one; loops at LexLoop or
                               EpochLoop; the other outputs, probed by
                               `probe`
```

- **Enter once.** The nested scope opens by entering each static binding
  its steps read, and the entered binding shadows the static one for every
  reader there. The plan names them ahead: it sorts each stratum's work
  outside its loop into static and non-static, and every input of a step
  carries its mutability. An entered arrangement shares the prelude's
  trace, so the static part is arranged once, however many epochs read it.
- **Inspect in place.** A static output is inspected where it is computed,
  at `()`, and is never entered just to be inspected. A deep static
  recursion emits many small batches, and each entered one would wake the
  nested scope **[E9]**.
- **One way.** A step is static only when every input is (Lemma 4), so no
  prelude step reads the nested scope.
- **Same snapshots.** `enter` maps `()` to epoch `0`, the minimum time,
  where every static update was before. A static output's rows report at
  epoch `0` too, the time they would enter at.
- **Batch is the empty case.** An all-static program has nothing to nest,
  so its engine is batch mode's.
- **Cost [E9].** The static part of a mixed program costs what it costs in
  an all-static one, in time and memory. On five flowlog-bench workloads, a
  mixed program runs within 5% of its all-static twin, against up to 16%
  before.

## Outputs

- **Static relations** are reported once, after the first epoch.
- **Append relations** report only insertions, and a total-clock dedup makes
  each insertion appear exactly once.
- **Mutable relations** report signed changes, as today.

`.printsize` is the accumulated snapshot size under every mutability.

## Code impact

Decided so far:

- **Mode is a property of each relation.** No program-level execution mode
  is derived from the mutabilities:
  - every collection has the weight of its own mutability;
  - the engine's shape is computed from the relations that need it.

  `--mode`, `Builder::mode` and `Config::mode` are gone. What remains
  program-wide is the engine's shape, and `Program::is_incremental` computes
  it from the inputs: any append or mutable input means an incremental
  engine.
- **Syntax.** An EDB's `.decl` ends in `static`, `append` or `mutable`, or
  names none, which means static. The three words are reserved. `Relation`
  keeps the declaration. A derived relation that declares one is rejected:
  its mutability is inferred.
- **Inference.** The stratifier assigns mutability per stratum: each
  stratum maps the fingerprint of every relation it reads or produces to
  one `Mutability`. A relation it reads has its final value, because a rule
  reading a relation runs after every rule producing it. So planning a
  stratum needs only that stratum's map.
  - A relation whose rules span strata has a value in each. A partial
    result from static inputs stays static, even when the stratum that
    completes it is mutable. A later stratum folds in what earlier ones
    produced, so its value is never lower.
  - A recursive stratum is one SCC, and all its heads share one value.
  - A relation that is both an EDB and an IDB (an `.input` or inline facts,
    plus rules) starts from its declared mutability. The declaration covers
    only the input, meaning whether outside data can still be inserted or
    deleted after the first epoch. The relation also holds what its rules
    derive, so it takes the most mutable of the declaration and its rules.
    A `static` input whose rules read a mutable relation is therefore
    mutable.
  - Strata are processed in evaluation order, so every body relation
    already has a value: an EDB's declaration, or the most recent stratum
    that produced it.
- **Weights.** `flowlog_runtime::diff` holds one type per mutability, always
  named with the module prefix:
  - `diff::Static` and `diff::Append` are presence;
  - `diff::Mutable = i32`.

  `txn::Diff` is an alias of `diff::Mutable`. `diff::Weight::one()` is the
  weight of one inserted row in each, `diff::Weight::count` reads each as a
  count, presence as one, and each weight's `Multiply` orders them by
  mutability: a product takes the larger weight. The reduce strategies
  live in `reduce/presence.rs` and `reduce/signed.rs`:
  `diff::Static` folds and settles, `diff::Append` folds and replaces,
  and `diff::Mutable` reduces; `operators/semilattice.rs` and
  `operators/aggregate.rs` are the two entries over them.
- **Generated code.** Only the inputs name a weight: each EDB's
  `new_collection`, `InputSession` and `Loader` carry its declared one.
  Every derived collection's weight follows by type inference from its
  operator's inputs, which is the propagation of
  [the assignment](#the-assignment) done by the compiler: a join's weight is
  the larger of its sides' (`Multiply`), and an antijoin's is the `Output`
  of its filter's `AntijoinStrategy`. Codegen records each collection's
  mutability (`Codegen::global_fp_to_mutability`) for the few places that must name it:
  - a union at a relation's weight lifts the parts below it: a rule over
    static relations only, an input binding, or a partial result from an
    earlier stratum, each lifted to the union's weight by `operators::lift`;
  - every keyed collection is arranged once, through `operators::arrange` or
    `operators::arrange_self`, which arrange an append collection as a set;
  - a semilattice relation's merge binds at the weight of its answers
    (`aggregate_mutability` of its union), which for append rows is
    mutable;
  - a recursive stratum takes the value its heads share, which picks the
    loop's time (below). Every collection the loop body produces has that
    value: each reads a feedback variable, and the planner factors the rest
    out as the stratum's prelude. So in a mutable loop only collections
    entered from outside can be static: a prelude result, which a join
    with the signed side reads as `+1`, or an earlier stratum's partial result
    for a head, which the loop's union lifts;
  - a static loop's semilattice leaves through `operators::semilattice_leave`,
    and its relation unions the fold with its other rows outside the loop;
  - the reports and the profiler's predictions follow each relation's
    weight.
- **Times.** `flowlog_runtime::time` names them at two levels. The engine's
  time is `time::Once = ()` or `time::Epoch = u32`. A collection's outer
  time follows its mutability: `Once` for a static one, in the
  [static prelude](#static-prelude), and `Epoch` otherwise. A loop's time
  refines its outer time with an iteration, ordered by the loop's
  mutability:

  | outer time | static loop | append loop | mutable loop |
  |---|---|---|---|
  | `Once` | `OnceLoop = Product<(), u16>` | none | none |
  | `Epoch` | none | `LexLoop = (u32, u16)` | `EpochLoop = Product<u32, u16>` |

  Loop times never meet: a loop's results leave to the outer time before
  another scope reads them, and `leave` maps `(e, i)` to `e` under both
  orders. Outer times meet only where a static binding enters the `Epoch`
  scope.
- **Engine shape, computed from the relations.** `Program::is_incremental`
  decides these, program-wide by nature: any input that can change after
  the first epoch needs `Ts = time::Epoch` and a transaction driver, and
  otherwise `Ts = time::Once` and a single run.
  - `Ts`;
  - the REPL or batch main, and the scaffold dependencies;
  - probes and the library engine choice.
- **Driver.** A static input loads once. The REPL loads its files and
  inline facts at the preload epoch, a static input's at `()`, then closes
  every static input before the first advance: an open one would hold the
  static prelude at `()`, and so the `Epoch` scope that reads it at epoch
  `0`. A `put` or `file` on a static relation is refused with
  `RuntimeError::StaticRelation`. The library `IncrementalEngine` offers a
  static relation only `insert_*` (`set_*` when nullary), staged before the
  first commit, which loads and closes it; a later call panics. An append
  input stays open like a mutable one (the `Inputs` container's `*_dynamic`
  methods drive both). Its `insert` loads with presence, and its `delete`
  is refused with `RuntimeError::AppendRelation`. The library engine offers
  an append relation `insert_*` (`set_*`) at any commit and no `remove_*`
  (`unset_*`). It offers a mutable relation both, and counts them: a
  nullary fact's `set_*` and `unset_*` calls in a transaction cancel as a
  row's `insert_*` and `remove_*` do, so they are not an assignment where
  the last call wins.
- **Output.** The emitter, the `Writer` trait, and the host, file, stdout and
  SQLite writers carry a signed *reported* change, `i32`, whatever the
  collection's weight. A static or append relation's presence reports as
  one insertion, at the inspector. The public `IncrementalResults` exposes
  it.

The remaining work is listed under [Plan](#plan), step 5.

## Evidence

The operator experiments ran outside the repository against the version of
`flowlog-runtime` available at the time.

- **E1** Append input `{1, 2, 2} | {1} | {2, 3}`: announcements `1@0, 2@0,
  3@2`, one each.
- **E2** Reach over `1->2->3->4->5`, then `+1->5`:
  - In-loop dedup emits `5` at `(0, 4)` and `(1, 1)`.
  - After `leave` it is announced at epochs `0` and `1`, and a lift counts
    it twice.
  - A `u32` dedup after `leave` keeps only `0`.
  - The `i32` reference nets `+1@0`.
- **E3** `S = {(1, a), (2, b)} | {(1, c), (3, d)}`:
  - Static `F = {1}`: the lookup gives `{(2, b), (3, d)}`, correct.
  - Append `F = {} | {2}`: a presence output keeps `(2, b)`, wrong.
  - Presence arms with an `i32` decode give `{(1, a), (1, c), (3, d)}`,
    correct.
- **E4** `R(1, _) = {20, 10} | {30} | {30, 5}`:
  - Presence count answers `2, 3, 4`, all three live as a set.
  - With supersede: `{(1, 4)}`, which equals `reduce_abelian`.
  - Without the input dedup the count reads `5`.
  - Presence `min` without a dedup answers `10, 5`, correct.
- **E5** Mutable `M` joined with a closed static `S` through
  `Multiply<Static> for i32`: correct snapshots across insert, delete and
  re-insert.
- **E6** 200 random seeds, 10 nodes, 8 epochs of 3 appended edges each.
  - Checked: TC, then `count` per source.
  - Both recipes matched a from-scratch oracle at every epoch, 200/200: the
    presence recipe (in-loop `first_occurrences`, leave dedup, supersede)
    and the `i32` one.
  - Without the leave dedup: 2984 repeat announcements and 782 wrong `count`
    snapshots.
- **E8** tested lexicographic loop timestamps with `threshold_semigroup`
  for presence dedup. The current implementation uses `arrange_set`.
  - Append TC matched the oracle for all 200 seeds, with no repeat
    announcements after `leave` and no leave dedup.
  - The presence `min` reduce compiled and ran inside the loop.
- **E7** Presence read as `+1` inside the join multiply, with no lift.
  - Setup: 200 seeds each at 10 nodes / 8 epochs and 40 nodes / 20 epochs.
    Append edges; mutable `M` and `F` with random insert and delete toggles.
  - Queries:
    - `M(x), TC(x, z)`;
    - `TC(x, z), !F(x)`;
    - `M(x), !T(x)` with `T(x) :- TC(x, _)`;
    - the same join inside TC's loop;
    - `M(x), E(x, y), E(y, z)`, joining `E` with `E` first.
  - With every presence operand deduped at the outer clock: 200/200 at both
    sizes.
  - Without the dedup after `leave`, or on the `E join E` intermediate, these
    queries fail:
    - the `M, TC` join and the `TC, !F` antijoin: 176 to 528 epoch snapshots;
    - `E join E`: 73 to 145.
  - The loop-local join passes without a dedup. `M, !T` passes too, but only
    by luck: its miscount only pushes the weight further negative.
  - Minimal repro: `R(5)` announced at epochs 0 and 1. The join emits
    `+1@0, +1@1`, then only `-1@3` after compaction, so `Q(5)` stays. With
    the leave dedup it emits `+1@0, -1@3`.
- **E9** Static prelude, end to end. Each checkout's `flowlog-compiler`
  builds the program: transitive closure over static edges on a random
  graph, joined with a mutable `Seed` over two transactions. The twin
  declares `Seed` static, so it runs as batch mode does. Both checkouts
  report the same sizes at every epoch. Median of 3 runs:

  | nodes, edges, workers | `LexLoop`, before | static prelude | all-static twin |
  |---|---|---|---|
  | 8000, 9600, 1   | 3.16 s, 262 MB  | 2.99 s, 244 MB  | 3.00 s, 243 MB  |
  | 8000, 9600, 8   | 0.68 s, 426 MB  | 0.62 s, 388 MB  | 0.63 s, 399 MB  |
  | 16000, 19200, 8 | 3.28 s, 1132 MB | 2.98 s, 1100 MB | 2.96 s, 1087 MB |

  The same on five flowlog-bench workloads. Each runs as is, all static,
  and as a mixed twin that joins a mutable `Query` with a static IDB over
  two transactions. Median of 3 at 32 workers, 8 for crdt, whose runs vary
  more than its columns differ; both checkouts report the same sizes at
  every epoch:

  | workload | all static | mixed, before | mixed, static prelude |
  |---|---|---|---|
  | cspa  | 7.12 s, 10006 MB | 8.21 s, 9579 MB   | 7.14 s, 9761 MB  |
  | galen | 3.73 s, 5046 MB  | 4.26 s, 5514 MB   | 3.84 s, 5082 MB  |
  | tc    | 6.16 s, 5060 MB  | 7.11 s, 8104 MB   | 6.40 s, 5477 MB  |
  | sg    | 16.36 s, 7629 MB | 19.01 s, 10567 MB | 16.79 s, 8517 MB |
  | crdt  | 2.45 s, 355 MB   | 2.55 s, 388 MB    | 2.50 s, 372 MB   |

  - An all-static program is unchanged, as its engine is.
  - crdt's 8 static outputs each come from a deep recursion. Entered to be
    inspected, they cost its mixed twin 19%; inspected in place, nothing.
- **E10** A loop out of iterations. Each checkout's `flowlog-compiler`
  builds `Nat(n) :- Seed(n).` and `Nat(n + 1) :- Nat(n), n < 70000.`, whose
  fixpoint holds 70,001 rows. A static `Seed` reads `0` from a file; an
  append or mutable one commits `0`, then `100000`. The same at 1 and 4
  workers:

  | `Seed`  | differential's `Variable` | `operators::Variable` |
  |---|---|---|
  | static  | 65,536 rows, exit 0 | the error, exit 1 |
  | append  | 65,536 rows, then a timely panic, exit 134 | the error, exit 1 |
  | mutable | 65,536 rows, then 1 row, exit 0 | the error, exit 1 |

  - **The edge.** At `n < 65533` every run settles in time: 65,534 rows,
    and `100000` too where it is committed. At `n < 65534` every run fails,
    with one error line and no panic.
  - **A cycle.** `A(n) :- Seed(n).`, `B(n) :- A(n).`, `C(n) :- B(n).` and
    `A(n + 1) :- C(n), n < 30000.` with an append `Seed` take three
    iterations a row. With one iteration in reserve, a runtime test of
    this loop makes timely panic ("Operator prematurely shut down"). With
    three, the compiled program fails in iteration 65532 with the error,
    exit 1, at 1 and 4 workers, and at `n < 20000` it writes 20,001 rows.
  - **A later epoch.** Committing `100000`, then `0`, then `5` writes the
    first epoch's row, fails the second epoch, and never runs the third.
  - **The library engines.** With differential's variable, `BatchEngine::run`
    returns 65,536 rows; an append engine's second commit hangs after a
    worker panics, and a mutable one returns 65,536 rows, then 1. With
    `operators::Variable`, `run` and every `commit` fail with the error,
    and dropping the engine returns.
  - **Cost.** Transitive closure over 9600 static, append or mutable edges
    on 8000 nodes, and `Nat` up to 60000, at 1 and 8 workers, median of 7:
    every time within 2.3%, with the same peak memory and sizes. Pinned to
    one core, 15 runs of transitive closure at 1 worker take 2.95 s of CPU
    before and 2.99 s after. Differential's variable built against the
    later runtime takes 2.99 s too, so the gap is code layout.
- **E11** The recursion limit. `flowlog-compiler` builds `Nat(n) :- Seed(n).`
  and `Nat(n + 1) :- Nat(n), n < 9.`, whose fixpoint of 10 rows takes 10
  iterations from a static `Seed` of `0`. The same at 1 and 4 workers:

  | `N` | `--error-at-recursion-limit N` | `--return-at-recursion-limit N` |
  |---|---|---|
  | 1  | the error, exit 1 | 1 row and the warning, exit 0 |
  | 3  | the error, exit 1 | 3 rows and the warning, exit 0 |
  | 10 | the error, exit 1 | 10 rows and the warning, exit 0 |
  | 11 | 10 rows, exit 0   | 10 rows, exit 0 |

  - **`N` = 10** is the conservative case: its rows are complete, but only
    an eleventh iteration would tell.
  - **Append**, returning at 3: committing `0` writes `0, 1, 2` and the
    warning; committing `5` then writes `5, 6, 7`, and the warning again.
    Erroring at 3 exits 1.
  - **Mutable**, returning at 3: committing `0`, then deleting `0` and
    inserting `8`, writes exactly `-0, -1, -2, +8, +9`, and the warning
    again, though `8` alone converges within 3: the sticky false positive.
    Erroring at 3 exits 1.
  - **Flags.** A limit of `0` or `65536`, or both flags at once, exits 2
    with a usage error. A program without loops takes either flag, and its
    code names no limit.
  - **DOOP** on `batik`, 16 workers, median of 3. The default limit costs
    nothing measurable: 10.46 s against 10.44 s before it, the same peak
    RSS, and the same 26 sizes. Returning at 5 takes 0.8 s and warns of 9
    relations; `ArrayIndexPointsTo`, in the same loop but still empty in
    its last iteration, comes out empty with no warning of its own.
    Erroring at 5 exits 1 with the 9 errors.

### Historical TC measurements

Both `LexLoop` rows below come from the [original E8 experiment][e8-report].
It used `threshold_semigroup` for loop dedup on both static and append data.
The current `arrange_set` implementation was introduced later.

[e8-report]: https://github.com/flowlog-rs/flowlog/blob/de6f46b645eae547ec3b3987cadfe30e58e1d170/docs/design/update-classes.md?plain=1#L378-L385

The experiment measured transitive closure on a random graph with 8 workers
on a 40-core host. The table reports the median of 3 runs. For the append
rows, 90% of edges loaded at epoch 0 and the rest arrived over 10 epochs.

| config (8000 nodes, 9600 edges) | time           | peak RSS |
|---------------------------------|----------------|----------|
| batch, `Present` at `()`        | 1.49 s         | 234 MB   |
| static-at-`u32`, `Present`      | 2.45 s         | 489 MB   |
| mutable-at-`u32`, all at epoch 0 | 3.56 s        | 743 MB   |
| append, 10 epochs (update time) | 6.39 s         | 781 MB   |
| append, no leave dedup          | 5.85 s         | 533 MB   |
| static, `LexLoop`                | 2.59 s         | 307 MB   |
| append, `LexLoop`, 10 epochs (update time) | 3.65 s | 354 MB |
| mutable, 10 epochs (update time) | 12.15 s       | 1042 MB  |

The same experiment also measured 4000 nodes and 6000 edges.

- **Batch against static-at-`u32` against mutable-at-`u32`:** 1.11 s / 1.37 s
  / 2.27 s.
- **Append updates against mutable updates:** 6.05 s against 13.13 s, and
  1.08 GB against 1.22 GB.

In that run, append updates took roughly half the time of mutable updates
and used less memory.

## Plan

Each step is its own PR. Steps 0 to 4 are done, as is the static prelude of
step 5.

0. **Weight types** (#354). Name the weights `diff::Static`, `diff::Append`
   (defined, unused) and `diff::Mutable`, and rename the `i32` and `present`
   spellings that mean a weight.
1. **Syntax and per-stratum inference** (#385). An EDB's `.decl` may say
   `static` / `mutable`, and a derived relation that does is rejected. The
   stratifier maps every relation each stratum reads or produces to a
   mutability, using the antijoin matrix, the aggregate rule, and one shared
   value per SCC.
2. **Collection mutability** (#387). Every planned collection carries a
   mutability, derived step by step from its inputs.
3. **Static plus mutable.**
   - `--mode`, `Builder::mode` and `Config::mode` are removed;
     `Program::is_incremental` decides the engine's shape.
   - Runtime: `Multiply` between `diff::Mutable` and `diff::Static` in both
     directions, the static-over-mutable antijoin below, and `LexLoop`.
   - Codegen derives each collection's weight from its mutability and lifts
     a relation's parts when their weights differ. The
     [static prelude](#static-prelude) runs static SCCs in `OnceLoop` scopes.
     Reports and profiler predictions account for each collection's mutability.
   - The antijoin implementation per matrix cell. The cell depends on the
     source's and the filter's mutabilities, not only the output's:

     | source \ filter | static | mutable |
     |---|---|---|
     | **static** | today's static antijoin, both arms `diff::Static` | static source arm as `+1`, a `diff::Mutable` negative arm, `diff::Mutable` output |
     | **mutable** | today's `diff::Mutable` antijoin, with the static filter joined through `Multiply` | today's `diff::Mutable` antijoin |

     One generic `operators::antijoin` covers all four: the output weight is the
     filter's weight times the source's, and each arm encodes by its own.
   - Driver: static inputs load once and close before the first advance;
     commands on them are refused.
   - A static input to a mutable loop enters at the minimum time, where
     consolidation handles repeats. Static recursion itself uses
     first-occurrence dedup across iterations.
   - Tests: runtime cells for the mixed join and antijoins and the
     `LexLoop`, and mixed fixtures (`tests/fixtures/mixed_*`).
4. **Append.**
   - `diff::Append` dispatch: `Multiply` with each of the other weights,
     the presence operators written once over a sealed `Presence` marker
     that Static and Append share, and `LexLoop` scopes for append SCCs.
   - For append collections, `operators::arrange` and `operators::arrange_self`
     use `arrange_set` with the shared presence `SetRewrite`. This keeps
     `Multiply<Mutable> for Append` exact without a lift or a second
     arrangement.
   - The antijoin's output weight by its filter's: signed under a filter
     that grows.
   - Aggregates and semilattices: each match or row becomes its key's weight
     once (an aggregate's fold, a semilattice's lift), and a reduce over the
     key's accumulated weight replaces its answer. No in-loop case:
     inference makes a loop with a semilattice over append rows mutable.
   - Driver: the shell refuses `delete` on an append relation, and the
     library engine offers it no `remove_*`.
   - Tests: runtime tests for the set arrangement, each antijoin cell, the
     dedup and the reduce, and the `append_*` fixtures through both
     lowering paths. An oracle that compares every epoch with a batch
     recompute over the accumulated inputs, and an ablation check that
     removing any required dedup fails, are still to be built.
5. **Performance and one engine.**
   - The [static prelude](#static-prelude) (#658): every static step runs
     once, at `()`, and the `Epoch` scope enters what it reads **[E9]**.
   - With the prelude, an all-static program is the case whose incremental
     part is empty, so the two engine shapes merge: one binary that loads,
     reports, and enters the transaction loop only when some input is
     mutable, and one library engine whose `commit` exists only then.
   - Open: the report format of the merged engine. A batch run writes a
     snapshot per relation, an incremental one a signed change per epoch.

## Open questions

- Append refuses every `delete`, of a fact it never saw included: the shell
  cannot tell that case from a real retraction without the relation's
  contents, and a silent no-op would hide a caller's bug.
- If append loops ever use a partial clock, should the planner choose
  dedup after `leave` per consumer or insert it and then optimize it away?
  The [historical TC measurements](#historical-tc-measurements) quantify
  the cost for that design. Current `LexLoop` feedback needs no such dedup.
- Aggregates over append input, outside loops, could stay presence when every
  consumer is itself only an output, avoiding the signed conversion. Is that
  worth a special case?
- Should a mutable loop's recursion-limit warning clear once an epoch
  converges within the limit? Telling its corrections in the last iteration
  from changes takes the dropped updates, accumulated across epochs.
