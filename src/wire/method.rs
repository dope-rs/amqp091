use crate::wire;

/// a method that waits for a reply
pub trait Method: wire::Frame {
    type Reply: wire::Reply;

    /// its name, if it changes something at the broker
    fn keeps(&self) -> Option<&'static str>;
}
