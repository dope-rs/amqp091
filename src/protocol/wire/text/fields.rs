use std::{marker, str};

use o3::buffer::{resident::Budget, storage::text::packed};
use wire::field;

use crate::failure::{self, wire};
use crate::protocol::wire::text::resident::Exact;
use crate::protocol::wire::text::short;
use crate::protocol::wire::{reader, schema};

pub(crate) struct View<'a, Schema, const N: usize> {
    fields: [short::Short<'a>; N],
    schema: marker::PhantomData<fn(Schema) -> Schema>,
}

type Input<'a, Schema, const N: usize> = Decoder<'a, Schema, [short::Short<'a>; N]>;

pub(crate) struct Decoder<'a, Schema, P = [short::Short<'a>; 0]> {
    reader: reader::Reader<'a>,
    len: usize,
    fields: P,
    schema: marker::PhantomData<fn(Schema) -> Schema>,
}

pub(crate) enum Decode {
    Failure(failure::Error),
    Read(reader::Fault),
    Utf8 {
        offset: usize,
        error: str::Utf8Error,
    },
    Nul {
        offset: usize,
    },
    Trailing {
        offset: usize,
        remaining: usize,
    },
}

pub(crate) struct Args<'input> {
    source: &'input [u8],
}

impl From<failure::Error> for Decode {
    fn from(error: failure::Error) -> Self {
        Self::Failure(error)
    }
}

impl From<reader::Error> for Decode {
    fn from(error: reader::Error) -> Self {
        Self::Read(reader::Fault { offset: 0, error })
    }
}

impl Decode {
    fn into_error(self) -> failure::Error {
        match self {
            Self::Failure(error) => error,
            Self::Read(error) => failure::Error::Decode(error),
            Self::Utf8 { offset, error } => failure::Error::Decode(reader::Fault {
                offset,
                error: reader::Error::Utf8 { offset: 0, error },
            }),
            Self::Nul { offset } => failure::Error::Protocol(wire::Fault::TextNul {
                kind: wire::Encoding::Short,
                offset,
            }),
            Self::Trailing {
                offset,
                remaining: left,
            } => failure::Error::Field(field::Fault::Trailing {
                offset,
                remaining: left,
            }),
        }
    }

    fn at(self, consumed: usize) -> Self {
        match self {
            Self::Read(reader::Fault { error, .. }) => Self::Read(reader::Fault {
                offset: consumed,
                error,
            }),
            error => error,
        }
    }
}

impl<'input> Args<'input> {
    pub(crate) const fn new(source: &'input [u8]) -> Self {
        Self { source }
    }

    pub(crate) fn decode<T, E>(
        self,
        decode: impl FnOnce(&mut reader::Reader<'input>) -> Result<T, E>,
    ) -> Result<T, failure::Error>
    where
        E: Into<Decode>,
    {
        let len = self.source.len();
        let mut input = reader::Reader::new(self.source);
        let value =
            decode(&mut input).map_err(|error| error.into().at(len - input.len()).into_error())?;
        if !input.is_empty() {
            return Err(Decode::Trailing {
                offset: len - input.len(),
                remaining: input.len(),
            }
            .into_error());
        }
        Ok(value)
    }

    pub(crate) fn empty(self) -> Result<(), failure::Error> {
        if self.source.is_empty() {
            Ok(())
        } else {
            Err(Decode::Trailing {
                offset: 0,
                remaining: self.source.len(),
            }
            .into_error())
        }
    }
}

impl<'a, Schema> Decoder<'a, Schema> {
    pub(crate) fn absent(self, _field: schema::Field<Schema, 0>) -> Input<'a, Schema, 1> {
        Decoder {
            reader: self.reader,
            len: self.len,
            fields: [short::Short::EMPTY],
            schema: self.schema,
        }
    }

    fn new(source: &'a [u8]) -> Self {
        Self {
            reader: reader::Reader::new(source),
            len: source.len(),
            fields: [],
            schema: marker::PhantomData,
        }
    }
}

impl<Schema, P> Decoder<'_, Schema, P> {
    pub(crate) fn read<T: reader::Primitive>(&mut self) -> Result<T, Decode> {
        let consumed = self.len - self.reader.len();
        self.reader.read().map_err(|error| {
            Decode::Read(reader::Fault {
                offset: consumed,
                error,
            })
        })
    }
}

impl<'a, Schema, const N: usize> Input<'a, Schema, N> {
    fn finish(self) -> Result<[short::Short<'a>; N], Decode> {
        if !self.reader.is_empty() {
            let left = self.reader.len();
            Err(Decode::Trailing {
                offset: self.len - left,
                remaining: left,
            })
        } else {
            Ok(self.fields)
        }
    }
}

impl<'a, Schema, P: schema::Append<short::Short<'a>>> Decoder<'a, Schema, P> {
    pub(crate) fn short<const INDEX: usize>(
        mut self,
        _field: schema::Field<Schema, INDEX>,
    ) -> Result<(short::Short<'a>, Decoder<'a, Schema, P::Next>), Decode> {
        const { assert!(INDEX == P::LEN) };
        let count = self.read::<u8>()?;
        let start = self.len - self.reader.len();
        let bytes = self.reader.bytes(usize::from(count)).map_err(|error| {
            Decode::Read(reader::Fault {
                offset: start,
                error,
            })
        })?;
        let text = str::from_utf8(bytes).map_err(|error| Decode::Utf8 {
            offset: start,
            error,
        })?;
        if let Some(offset) = text.find('\0') {
            return Err(Decode::Nul {
                offset: start + offset,
            });
        }
        let valid = short::Short::record(short::admitted(text));
        Ok((
            valid,
            Decoder {
                reader: self.reader,
                len: self.len,
                fields: self.fields.append(valid),
                schema: self.schema,
            },
        ))
    }
}

fn decode<'a, Schema, const N: usize, T>(
    source: &'a [u8],
    parse: impl FnOnce(Decoder<'a, Schema>) -> Result<(T, Input<'a, Schema, N>), Decode>,
) -> Result<(T, [short::Short<'a>; N]), Decode> {
    let (value, decoder) = parse(Decoder::new(source))?;
    Ok((value, decoder.finish()?))
}

impl<Schema> Decoder<'_, Schema> {
    pub(crate) fn decode<'input>(
        source: &'input [u8],
        field: schema::Field<Schema, 0>,
    ) -> Result<short::Short<'input>, failure::Error> {
        let (valid, _) = decode::<Schema, 1, _>(source, |decoder| decoder.short(field))
            .map_err(Decode::into_error)?;
        Ok(valid)
    }

    pub(crate) fn hold<'input, T>(
        source: &'input [u8],
        field: schema::Field<Schema, 0>,
        parse: impl FnOnce(&mut Input<'input, Schema, 1>) -> Result<T, Decode>,
    ) -> Result<(T, short::Short<'input>), failure::Error> {
        let ((value, valid), _) = decode(source, |decoder| {
            let (valid, mut decoder) = decoder.short(field)?;
            Ok(((parse(&mut decoder)?, valid), decoder))
        })
        .map_err(Decode::into_error)?;
        Ok((value, valid))
    }

    pub(crate) fn retain<'input, 'd, T>(
        source: &'input [u8],
        budget: &Budget<'d>,
        parse: impl FnOnce(
            Decoder<'input, Schema>,
        )
            -> Result<((T, short::Short<'input>), Input<'input, Schema, 1>), Decode>,
    ) -> Result<(T, Exact<'d>), failure::Error> {
        let ((value, valid), _) = decode(source, parse).map_err(Decode::into_error)?;
        Ok((
            value,
            Exact::try_copy(valid, wire::Allocation::Short, budget)?,
        ))
    }
}

impl<'input, Schema, const N: usize> View<'input, Schema, N> {
    pub(crate) fn decode<T>(
        source: &'input [u8],
        parse: impl FnOnce(Decoder<'input, Schema>) -> Result<(T, Input<'input, Schema, N>), Decode>,
    ) -> Result<(T, Self), failure::Error> {
        const { assert!(N > 0) };
        let (value, fields) = decode(source, parse).map_err(Decode::into_error)?;
        Ok((
            value,
            Self {
                fields,
                schema: marker::PhantomData,
            },
        ))
    }

    pub(crate) fn get<const INDEX: usize>(
        &self,
        field: schema::Field<Schema, INDEX>,
    ) -> &'input str {
        const { assert!(INDEX < N) };
        self.fields[field.index()].value()
    }
}

pub(crate) struct Packed<Schema> {
    fields: [packed::Inline<255>; 3],
    schema: marker::PhantomData<fn(Schema) -> Schema>,
}

impl<Schema> Default for Packed<Schema> {
    fn default() -> Self {
        Self {
            fields: [packed::Inline::EMPTY; 3],
            schema: marker::PhantomData,
        }
    }
}

impl<Schema> Packed<Schema> {
    pub(crate) fn copy_from(&mut self, source: &View<'_, Schema, 3>) {
        for (from, to) in source.fields.iter().zip(&mut self.fields) {
            to.assign(from.bounded());
        }
    }

    pub(crate) fn get<const INDEX: usize>(&self, field: schema::Field<Schema, INDEX>) -> &str {
        const { assert!(INDEX < 3) };
        self.fields[field.index()].as_str()
    }
}
