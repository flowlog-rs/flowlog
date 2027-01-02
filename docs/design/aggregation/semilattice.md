# Semilattice relations

```text
.decl Dist(n: int32, d: min<int32>)
Dist(s, 0) :- Source(s).
Dist(y, d + w) :- Dist(x, d), Edge(x, y, w).
```

A semilattice column makes the relation hold, per value of its other columns,
only the least (`min`) or greatest (`max`) value any rule derives. Every
rule's rows are unioned first, so rules of one relation never disagree. The
merge is idempotent and monotone, which is what lets it sit inside a loop.
`sum` and `count` are not semilattices and are rejected; the runtime's
`operators::semilattice` would not compile with one either, as it takes only an
`Idempotent` merge.

The word is for that merge: one operation, commutative, associative and
idempotent. A lattice has two such operations, and nothing here uses a
second.

A non-recursive relation may be a semilattice too; it is then the plain
"union, then aggregate" that a per-relation aggregate used to mean.

This is the old per-relation reduce, renamed for what it is. Its mutability
follows [Mutability](../mutability.md#aggregation); in-loop semilattices over
signed input keep the restrictions described there.

## Why on the declaration

The merge is a property of the relation, not of one rule. Marking it in rule
heads (`Dist(y, min(d + w)) :- ...`, as Dyna's `min=` and BigDatalog's
`mmin` do) would require every rule of the relation to carry the same mark,
bringing back a consistency check and leaving a rule without the mark
ambiguous. Systems with recursive lattices declare them with the relation:

| System | Declaration |
|---|---|
| Flix | `lat Dist(x: Int32; Down[Int32])`: key columns, then the lattice column |
| Ascent | `lattice dist(Node, Dual<u32>);`: the last column is the lattice |
| egglog | `(function dist (i64) i64 :merge (min old new))` |
| Bloom^L | lattice-typed state, such as `lmax :best` |

Soufflé's subsumption (`Dist(x, d1) <= Dist(x, d2) :- d2 <= d1.`) states
which row dominates another in a rule of its own; it covers any partial
order, at the cost of more text for `min` and `max`.

FlowLog follows the same idea: the merge wraps the column's type,
`d: min<int32>`, so the declaration says which column merges and how, and
rules stay plain. The key is every other column, so no separator is
needed in rules, unlike Flix's `Dist(x; d)`. A merge the program declares
takes the same place, `c: join<Val>`
([below](#a-semilattice-the-program-declares)). A relation has at most one
semilattice column; a `min` or `max` one is of a numeric or string type, or of
a tuple of such types. Strings merge in the order `<` compares them: by
their text, even under `--str-intern`.

A tuple merges field by field: the first field decides, and each later one
breaks a tie of those before it. So the fields after the first stay with
the row that wins, which keeps what a plain `min` or `max` drops, such as
the node a shortest path came from, the least such node when several tie:

```text
.type Best = (d: int32, pred: int32)
.decl Dist(n: int32, best: min<Best>)
Dist(s, (0, s)) :- Source(s).
Dist(y, (d + w, x)) :- Dist(x, b), (d, _) = b, Edge(x, y, w).
```

A `max` over `(time, value)` keeps each key's latest value the same way.
A field of another type, a `bool` or an algebraic data type, is rejected,
as `<` orders neither.

## A semilattice the program declares

```text
.type Val = Top {} | Cst { v: int32 }
.extern semilattice join<Val>
.decl Value(var: int32, c: join<Val>)
Value(x, $Cst(c)) :- Assign(x, c).
Value(x, v) :- Copy(x, y), Value(y, v).
```

`min` and `max` are built in. Any other merge is a function of the program's
own: `.extern semilattice` declares its name and the one type it merges, and a
semilattice column names it where `min` would stand. The column's type must be
the declared one, under any of its names: a subtype of it, or another tuple of
the same fields, is another type, as it is in a rule. The function is written
in the Rust file that holds the program's `.extern fn` functions, so no two of
either kind share a name:

```rust
use super::adt::Val;

pub fn join(held: &mut Val, new: &Val) {
    if held != new {
        *held = Val::Top;
    }
}
```

It merges `new` into `held`, as Differential Dataflow's
`Semigroup::plus_equals` adds one weight into another, and the runtime
calls it as one. The function must be a semilattice's operation: rows
merge to the same value in any order and grouping, and merging a value
into itself leaves it as it is, so that a row derived twice, or again in a
later round, merges as one. FlowLog does not check these laws. No value
stands for "no rows": a key no rule derives has no row, so the function
needs no least value, and a greatest one such as `Top` is the type's own
to define.

The function sees a value as the generated code stores it:

| Column type | The function's `T` |
|---|---|
| a number | its Rust type; `f32` or `f64` for a float |
| `string` | `String`, with and without `--str-intern` |
| a tuple | a Rust tuple of its fields, or the runtime's `RowN` past 12 |
| an algebraic data type | the generated `enum`, `super::adt::Val` |

Inside a tuple or an algebraic data type a float is an `OrderedFloat`,
and under `--str-intern` a string there is a `Symbol`, the runtime's
types for them. A tuple of more than 12 fields, which the standard library
neither orders nor hashes, is the runtime's `flowlog_runtime::row::RowN`
for its width `N`, a struct of the same fields in order: `Row13(a, b, ...)`
builds one of 13, and `.0` reads its first.

## A function of a value

What a rule computes from a value of a declared type is an `.extern fn`,
which takes and returns a declared type as it does a built-in one:

```text
.extern fn plus(a: Val, b: Val) -> Val
Value(x, plus(a, b)) :- Add(x, y, z), Value(y, a), Value(z, b).
```

```rust
pub fn plus(a: Val, b: Val) -> Val {
    match (a, b) {
        (Val::Cst(a), Val::Cst(b)) => Val::Cst(a + b),
        (Val::Top, _) | (_, Val::Top) => Val::Top,
    }
}
```

An argument is held to its parameter's type as a value is to the type of a
variant's field: a subtype of it passes, and a sibling subtype, its parent, or
another tuple of the same fields needs an `as()`. The result is of the type
the declaration names, as a variable is of its column's, and is held the same
way where it goes: it fills a column of that type or of its parent. The
function takes a tuple or an algebraic data type by value, as the table above
gives it. A tuple it returns is taken apart through a variable, as a column's
is: `r = clip(a, b), (lo, hi) = r`.

The greatest value below two others, which Flix computes where one lattice
variable stands in two body atoms, is such a function:
`R(k, low(a, c)) :- A(k, a), C(k, c).` Its result rises as `a` and `c` do,
so it may fill `R`'s semilattice column inside their loop.

## Reading a value inside its loop

Inside the loop that derives it, a semilattice value may still improve, and a
static loop retracts nothing: a rule there can read a value a later round
beats (#600). So in a recursive stratum, the value of a semilattice column the
stratum derives may only go into a semilattice column of the rule's head, be
compared, or be ignored with `_`. The stratifier rejects every other use
(`SemilatticeValueUseInRecursion`). Another column of the head would keep
every value the semilattice passed through as a row. Another atom of the body,
even in a semilattice column of its own, would match rows on a value a later
round beats; what a pattern in the atom computes from the value counts too,
as in `Held($Cst(d + 1))`. An aggregate that mentions the value would carry
it on in its answer. A variable assigned from the value stands for its
expression and goes only where the value may: `t = d + 1` may fill the
head's semilattice column, and may not feed a negated atom. A field taken out
of a tuple value, as `d` is by `(d, _) = b`, is such a variable. A variable
another atom binds is no such variable: `Edge(_, _, t), t = d + 1` compares
the two, and so does `(d, _) = b, Edge(_, _, d)`, which is accepted where
the value itself in `Edge`'s column is not. A variable of a pattern in the
value's place, as `c` is in `Value(x, $Cst(c))`, is held to the rule of the
value itself: `Edge(_, _, c)` is rejected, and `Edge(_, _, t), t = c`
compares the two.

```text
Dist(y, d + w) :- Seen(x, d), Edge(x, y, w).
Seen(n, d) :- Dist(n, d).    // rejected: `Seen` is in `Dist`'s loop
```

A rule of a later stratum reads the final value and may use it anywhere.
Flix draws the same line for the head and for the plain columns of a body
atom: a lattice variable takes no relational position unless `fix` puts
the read after the fixpoint. It admits the variable in the lattice
position of another body atom and does not follow it through a `let`;
FlowLog rejects both, as a shared variable here is an equality join. What
a rule computes from the value in its head, or tests of it, must keep the
semilattice's order; that is not checked.

## Planner: `Semilattice`

Nothing of a rule: a rule deriving a semilattice relation plans as any other,
and its head is a plain head, shared like any other. The merge is the
relation's. Codegen reads the semilattice column and its `min`, `max` or
declared semilattice from the declaration and reduces the union of the
relation's heads by it, grouped by every other column; inside a loop that reduce
is the loop's merge, and at its exit it folds the rounds' answers once more. The
stratifier values a semilattice relation as an aggregate over its rows, those
its rules derive and those its input loads (`aggregate_mutability`): static over
static rows, mutable otherwise.

The runtime's `operators::semilattice` takes the paths of an aggregate's
evaluation ([Aggregate expressions](aggregate.md#planner-aggregate)) over
the relation's own rows. Those rows are never arranged by anything else,
so a mutable semilattice arranges them itself and reduces, and a presence one
lifts each row to a weight, settled or replaced. No group is answered
without a row.

The per-rule head reduce of #427 is gone with it: a rule's last step is
its head, and no transformation reduces.

## Open questions

- More than one semilattice column.
- Checking a declared semilattice's laws, which a wrong function breaks
  without an error.
- Recursive `count` and `sum` with a monotone meaning (BigDatalog's
  `mcount`, `msum`), as further semilattice kinds if needed.
- Merging an input-only semilattice relation, whose loaded rows now pass as
  they are.
