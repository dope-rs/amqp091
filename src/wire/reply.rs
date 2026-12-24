/// the reply to a `Method`
pub trait Reply: Sized {
    /// class and method
    const ID: (u16, u16);
    /// reads the fields behind the class and method
    fn read(input: &[u8]) -> Result<Self, crate::Error>;
}
