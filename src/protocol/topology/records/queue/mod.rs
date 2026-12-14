use crate::protocol::wire::text::short;

mod bind;
mod current;
mod cursor;
mod declare;
mod delete;
mod key;
mod token;

pub(crate) use bind::{Bind, Bound};
pub(crate) use current::Current;
pub(crate) use cursor::Cursor;
pub(crate) use declare::Declare;
pub(crate) use delete::Delete;
pub(crate) use key::Key;
pub(crate) use token::Token;

pub(crate) enum Tag {}

/// None follows the queue name across recovery; Some is a literal routing key.
pub(in crate::protocol::topology) fn routing_key<'a>(
    name: short::Short<'a>,
    key: short::Short<'a>,
) -> Option<short::Short<'a>> {
    (!(name.is_empty() && key.is_empty())).then_some(key)
}
