//! Inputs: the rows each run loads into the program's input relations.

use super::collection::Collection;
use crate::error::Origin;
use crate::error::RuntimeError;
use crate::io::Relation;
use crate::io::input::decode::Decode;

/// Loads the rows `staged` for relation `R`, decoded, in order.
///
/// # Errors
///
/// Returns the first row that cannot be decoded, as the dataflow's loader
/// would.
pub fn input<R: Relation, U>(staged: &[U]) -> Result<Collection<R::Loaded>, RuntimeError>
where
    R::Tuple: Decode<U>,
{
    let mut loaded = Vec::with_capacity(staged.len());
    for row in staged {
        let tuple = <R::Tuple as Decode<U>>::decode(row).map_err(|source| RuntimeError::Load {
            relation: R::NAME,
            origin: Origin::Rows,
            source: Box::new(source),
        })?;
        loaded.push(R::load(tuple));
    }
    Ok(Collection::from_vec(loaded))
}

/// Returns `rows` with relation `R`'s inline facts. Called once every
/// input's rows are loaded, the order the dataflow's loaders load them in,
/// so strings intern in the same order.
#[must_use]
pub fn with_facts<R: Relation>(rows: Collection<R::Loaded>) -> Collection<R::Loaded> {
    let mut facts = R::facts().into_iter().peekable();
    if facts.peek().is_none() {
        return rows;
    }
    let mut loaded = rows.into_vec();
    loaded.extend(facts.map(R::load));
    Collection::from_vec(loaded)
}
