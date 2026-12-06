use datafusion::common::internal_err;
use datafusion::error::Result;
use num_traits::AsPrimitive;
use std::ops::{AddAssign, DivAssign, MulAssign};

/// Converts a slice of type `I` to a `Vec<O>` using `as`-style primitive casting.
pub(crate) fn vec_cast<I, O>(input: &[I]) -> Vec<O>
where
    I: AsPrimitive<O>,
    O: Copy + 'static,
{
    input.iter().map(|v| v.as_()).collect()
}

/// Adds each element of `other` into the corresponding element of `one`, converting types via `AsPrimitive`.
pub(crate) fn element_wise_sum<I, O>(mut one: Vec<I>, other: &[O]) -> Result<Vec<I>>
where
    I: AddAssign + Copy + 'static,
    O: AsPrimitive<I> + 'static,
{
    if one.len() != other.len() {
        return internal_err!("Cannot do an element wise sum of two vectors of different lengths");
    }
    for i in 0..one.len() {
        one[i] += other[i].as_();
    }
    Ok(one)
}

/// Multiplies every element of `one` by the scalar `other`, converting types via `AsPrimitive`.
pub(crate) fn vec_mul<I, O>(mut one: Vec<I>, other: O) -> Vec<I>
where
    I: MulAssign + Copy + 'static,
    O: AsPrimitive<I> + 'static,
{
    for el in one.iter_mut() {
        *el *= other.as_();
    }
    one
}

/// Divides every element of `one` by the scalar `other`, converting types via `AsPrimitive`.
pub(crate) fn vec_div<I, O>(mut one: Vec<I>, other: O) -> Vec<I>
where
    I: DivAssign + Copy + 'static,
    O: AsPrimitive<I> + 'static,
{
    for el in one.iter_mut() {
        *el /= other.as_();
    }
    one
}
