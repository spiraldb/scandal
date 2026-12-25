//! The owner's tables.

use core::marker::PhantomData;

/// Everything an owner holds.
#[derive(Clone, Debug)]
pub(crate) struct State<J, V, E> {
    payload: PhantomData<(J, V, E)>,
}
