//! Time type codegen for the `(Data, Diff, Time)` triple, at the two levels
//! tabled in `flowlog_runtime::time`: the outer time of each step outside a
//! loop, which follows its mutability, and each loop's inner time, which
//! refines it.

use flowlog_parser::Mutability;
use flowlog_profiler::TimeOrder;
use proc_macro2::TokenStream;
use quote::quote;

use crate::Codegen;
use crate::CodegenError;

// =============================================================================
// OuterTime
// =============================================================================

/// The outer time a collection is computed at. A static collection never
/// changes, so every engine computes it once, in the dataflow's own scope at
/// `time::Once`. A collection that can change is recomputed each epoch, in
/// the scope an incremental engine nests at `time::Epoch`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum OuterTime {
    Once,
    Epoch,
}

impl OuterTime {
    /// Returns the outer time of a collection with `mutability`.
    #[must_use]
    pub(crate) fn from_mutability(mutability: Mutability) -> Self {
        match mutability {
            Mutability::Static => Self::Once,
            Mutability::Append | Mutability::Mutable => Self::Epoch,
        }
    }

    /// Returns the runtime time type of the outer time.
    #[must_use]
    pub(crate) fn time_tokens(self) -> TokenStream {
        match self {
            Self::Once => quote! { ::flowlog_runtime::time::Once },
            Self::Epoch => quote! { ::flowlog_runtime::time::Epoch },
        }
    }
}

// =============================================================================
// LoopTime
// =============================================================================

/// The inner time of a loop: its outer time refined with an iteration
/// counter, in the order the loop's mutability allows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LoopTime {
    /// `time::OnceLoop`: the iterations of a static loop, which every
    /// engine runs once.
    Once,
    /// `time::LexLoop`: epoch first, then iteration, for a loop whose
    /// collections never lose a row.
    Lex,
    /// `time::EpochLoop`: an epoch and an iteration, ordered only when
    /// both agree.
    Epoch,
}

impl LoopTime {
    /// Returns the runtime time type of the loop.
    #[must_use]
    pub(crate) fn time_tokens(self) -> TokenStream {
        match self {
            Self::Once => quote! { ::flowlog_runtime::time::OnceLoop },
            Self::Lex => quote! { ::flowlog_runtime::time::LexLoop },
            Self::Epoch => quote! { ::flowlog_runtime::time::EpochLoop },
        }
    }

    /// Returns the summary a feedback edge advances a time by: one
    /// iteration, at the same outer time.
    #[must_use]
    pub(crate) fn step_tokens(self) -> TokenStream {
        match self {
            Self::Once => quote! { ::flowlog_runtime::timely::order::Product::new((), 1) },
            Self::Lex => quote! { (0, 1) },
            Self::Epoch => quote! { ::flowlog_runtime::timely::order::Product::new(0, 1) },
        }
    }

    /// Returns how the loop's times are ordered: totally for every loop
    /// time but `EpochLoop`. An operator that reads changes in time order
    /// needs a total one.
    #[must_use]
    pub(crate) fn order(self) -> TimeOrder {
        match self {
            Self::Once | Self::Lex => TimeOrder::Total,
            Self::Epoch => TimeOrder::Partial,
        }
    }
}

/// Returns how the times of a step are ordered, given the inner time of
/// the loop it runs in, or `None` outside any loop, where it runs at its
/// outer time, `Once` or `Epoch`, and both are total.
#[must_use]
pub(crate) fn time_order(loop_time: Option<LoopTime>) -> TimeOrder {
    loop_time.map_or(TimeOrder::Total, LoopTime::order)
}

// =============================================================================
// Engine and loop times
// =============================================================================

impl Codegen {
    /// Returns `type Ts = ...;`, the engine's time, which its driver
    /// advances and its outputs are emitted at: `time::Epoch` when some
    /// input can change, else `time::Once`.
    pub(crate) fn outer_time_tokens(&self) -> TokenStream {
        let time = self.engine_time().time_tokens();
        quote! { type Ts = #time; }
    }

    /// Returns the engine's time: `Epoch` when some input can change, else
    /// `Once`.
    #[must_use]
    pub(crate) fn engine_time(&self) -> OuterTime {
        if self.program.is_incremental() {
            OuterTime::Epoch
        } else {
            OuterTime::Once
        }
    }

    /// Returns the inner time of a loop whose heads have `mutability`: a
    /// static loop's is [`LoopTime::Once`] in every engine, an append
    /// loop's [`LoopTime::Lex`], and a mutable loop's [`LoopTime::Epoch`].
    ///
    /// Returns an internal error for an append or mutable loop in an engine
    /// that runs once: no input there can change, so the planner cannot
    /// produce one.
    pub(crate) fn loop_time(&self, mutability: Mutability) -> Result<LoopTime, CodegenError> {
        match (self.engine_time(), mutability) {
            (OuterTime::Once | OuterTime::Epoch, Mutability::Static) => Ok(LoopTime::Once),
            (OuterTime::Once, Mutability::Append | Mutability::Mutable) => {
                Err(CodegenError::internal(format!(
                    "a {mutability} loop in an engine without an input that changes"
                )))
            }
            (OuterTime::Epoch, Mutability::Append) => Ok(LoopTime::Lex),
            (OuterTime::Epoch, Mutability::Mutable) => Ok(LoopTime::Epoch),
        }
    }
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::*;
    use crate::test_harness::codegen;

    /// A static input only, so the engine runs once.
    const ONCE: &str = ".decl R(x: int32)\n.input R\n.output R\n";
    /// An append input, so the engine's epochs advance.
    const EPOCHS: &str = ".decl R(x: int32) append\n.input R\n.output R\n";

    /// A loop's time follows its heads' mutability: a static loop runs once
    /// in every engine, an append loop takes the lexicographic time, and a
    /// mutable loop the product.
    // Cases: program, mutability, loop time.
    #[rstest]
    #[case(ONCE, Mutability::Static, LoopTime::Once)]
    #[case(EPOCHS, Mutability::Static, LoopTime::Once)]
    #[case(EPOCHS, Mutability::Append, LoopTime::Lex)]
    #[case(EPOCHS, Mutability::Mutable, LoopTime::Epoch)]
    fn a_loops_time_follows_its_mutability(
        #[case] program: &str,
        #[case] mutability: Mutability,
        #[case] expected: LoopTime,
    ) {
        let time = codegen(program)
            .loop_time(mutability)
            .expect("a loop the engine admits");
        assert_eq!(time, expected);
    }

    /// Each feedback edge steps one iteration at the same outer time, and
    /// the product is the one time whose pairs are not all ordered.
    // Cases: loop time, (runtime type, feedback step, order).
    #[rstest]
    #[case(
        LoopTime::Once,
        (
            quote! { ::flowlog_runtime::time::OnceLoop },
            quote! { ::flowlog_runtime::timely::order::Product::new((), 1) },
            TimeOrder::Total,
        )
    )]
    #[case(
        LoopTime::Lex,
        (quote! { ::flowlog_runtime::time::LexLoop }, quote! { (0, 1) }, TimeOrder::Total)
    )]
    #[case(
        LoopTime::Epoch,
        (
            quote! { ::flowlog_runtime::time::EpochLoop },
            quote! { ::flowlog_runtime::timely::order::Product::new(0, 1) },
            TimeOrder::Partial,
        )
    )]
    fn a_loop_time_names_its_type_step_and_order(
        #[case] time: LoopTime,
        #[case] expected: (TokenStream, TokenStream, TimeOrder),
    ) {
        let (inner_time, step, order) = expected;
        assert_eq!(
            (
                time.time_tokens().to_string(),
                time.step_tokens().to_string(),
                time.order(),
            ),
            (inner_time.to_string(), step.to_string(), order),
        );
    }

    /// An engine that runs once has no input that changes, so a loop whose
    /// heads could change is a planner bug.
    #[rstest]
    #[case(Mutability::Append)]
    #[case(Mutability::Mutable)]
    fn a_changing_loop_in_a_once_engine_is_an_internal_error(#[case] mutability: Mutability) {
        let error = codegen(ONCE)
            .loop_time(mutability)
            .expect_err("no input of a once engine changes");
        assert!(matches!(error, CodegenError::Internal(_)));
    }
}
