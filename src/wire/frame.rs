use o3::data::bytes::write;

/// a method that can be written
pub trait Frame {
    /// class and method
    const ID: (u16, u16);
    fn write(&self, out: &mut write::Window<'_>) -> Result<(), crate::Error>;
}

impl<M: Frame> Frame for &M {
    const ID: (u16, u16) = M::ID;
    fn write(&self, out: &mut write::Window<'_>) -> Result<(), crate::Error> {
        M::write(self, out)
    }
}
