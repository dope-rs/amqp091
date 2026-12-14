use std::cmp;

use dope_test::harness::peer::Stream;

use crate::common::amqp::Error;

pub trait Read {
    fn read(&mut self, buffer: &mut [u8]) -> Result<usize, Error>;

    fn read_exact(&mut self, mut buffer: &mut [u8]) -> Result<(), Error> {
        while !buffer.is_empty() {
            let count = self.read(buffer)?;
            if count == 0 {
                return Err(Error::UnexpectedEof);
            }
            buffer = &mut buffer[count..];
        }
        Ok(())
    }
}

pub trait Write {
    fn writev(&mut self, buffers: &[&[u8]]) -> Result<usize, Error>;
}

impl Read for Stream<'_> {
    fn read(&mut self, buffer: &mut [u8]) -> Result<usize, Error> {
        Stream::read(self, buffer).map_err(Error::Io)
    }
}

impl Read for &Stream<'_> {
    fn read(&mut self, buffer: &mut [u8]) -> Result<usize, Error> {
        Stream::read(self, buffer).map_err(Error::Io)
    }
}

impl Write for Stream<'_> {
    fn writev(&mut self, buffers: &[&[u8]]) -> Result<usize, Error> {
        Stream::writev(self, buffers).map_err(Error::Io)
    }
}

impl Write for &Stream<'_> {
    fn writev(&mut self, buffers: &[&[u8]]) -> Result<usize, Error> {
        Stream::writev(self, buffers).map_err(Error::Io)
    }
}

impl Read for &[u8] {
    fn read(&mut self, buffer: &mut [u8]) -> Result<usize, Error> {
        let count = buffer.len().min(self.len());
        buffer[..count].copy_from_slice(&self[..count]);
        *self = &self[count..];
        Ok(count)
    }
}

pub struct Duplex<const IN: usize, const OUT: usize> {
    pub(crate) input: [u8; IN],
    pub(crate) output: [u8; OUT],
    pub(crate) read: usize,
    pub(crate) written: usize,
    pub(crate) read_max: usize,
    pub(crate) write_max: usize,
    pub(crate) writes: usize,
    pub(crate) vectors: [usize; 3],
}

impl<const IN: usize, const OUT: usize> Read for Duplex<IN, OUT> {
    fn read(&mut self, buffer: &mut [u8]) -> Result<usize, Error> {
        let input = self.input.get(self.read..).ok_or(Error::ReadOffset)?;
        let length = cmp::min(buffer.len(), cmp::min(self.read_max, input.len()));
        buffer[..length].copy_from_slice(&input[..length]);
        self.read += length;
        Ok(length)
    }
}

impl<const IN: usize, const OUT: usize> Write for Duplex<IN, OUT> {
    fn writev(&mut self, buffers: &[&[u8]]) -> Result<usize, Error> {
        let output = self
            .output
            .get_mut(self.written..)
            .ok_or(Error::WriteOffset)?;
        let writes = self.writes.checked_add(1).ok_or(Error::WriteCount)?;
        if let Some(length) = self.vectors.get_mut(self.writes) {
            *length = buffers.len();
        }
        self.writes = writes;
        let mut capacity = cmp::min(self.write_max, output.len());
        let mut written = 0;
        for buffer in buffers {
            let length = cmp::min(buffer.len(), capacity);
            output[written..written + length].copy_from_slice(&buffer[..length]);
            written += length;
            capacity -= length;
            if capacity == 0 {
                break;
            }
        }
        self.written += written;
        Ok(written)
    }
}
