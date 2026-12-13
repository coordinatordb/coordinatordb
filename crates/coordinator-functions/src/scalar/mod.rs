/*!
 * Scalar (row-at-a-time) built-in functions, split into families so each family
 * owns its own file. This hub only declares the families and fans out
 * registration; it holds no function implementations itself.
 */

use crate::FunctionRegistry;

pub(crate) mod bits;
pub(crate) mod cityhash;
pub(crate) mod composite;
pub(crate) mod convert;
pub(crate) mod hash;
pub(crate) mod math;
mod membership;
pub(crate) mod misc;
pub(crate) mod random;
mod search;
pub(crate) mod sequence;
pub(crate) mod string;
mod vector;

/**
 * Register every scalar family (misc, string, math, convert, composite) into `reg`'s scalar namespace.
 * Adding a family is a one-line change here plus its own module.
 */
pub(crate) fn register(reg: &mut FunctionRegistry) {
    misc::register(reg);
    bits::register(reg);
    random::register(reg);
    hash::register(reg);
    membership::register(reg);
    string::register(reg);
    math::register(reg);
    convert::register(reg);
    composite::register(reg);
    vector::register(reg);
    search::register(reg);
    sequence::register(reg);
}
