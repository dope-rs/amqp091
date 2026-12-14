use dope_amqp091::service::cancel::rounds::Rounds;
use dope_amqp091::state::channel::cancel::lanes::Kind;
use o3::depot::queue::round::Bounds;

pub trait Turns {
    fn raise(&self, offset: u16, kind: Kind, node: u32) -> Result<(), Bounds>;
}

impl Turns for Rounds<u32> {
    fn raise(&self, offset: u16, kind: Kind, node: u32) -> Result<(), Bounds> {
        let value = u32::from(offset) * 100 + node;
        self.seat(offset, kind, node, value)?.raise(value);
        Ok(())
    }
}
