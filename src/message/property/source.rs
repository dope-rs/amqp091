use std::num;

use o3::buffer::{
    hold, resident,
    storage::{Shared, text::packed},
};

use crate::failure;
use crate::message::field::view;
use crate::message::property::{Properties, Text};

pub(crate) enum State<'input, 'd> {
    Empty(Properties<Shared<resident::State<'d>>, view::TableSpan>),
    Resident(Source<'input, 'd>),
}

pub(crate) struct Source<'input, 'd> {
    props: Properties<&'input [u8], view::TableSpan>,
    budget: resident::Budget<'d>,
    demand: num::NonZero<usize>,
}

impl<'input, 'd> State<'input, 'd> {
    pub(crate) fn try_new(
        flags: u16,
        bytes: &'input [u8],
        budget: resident::Budget<'d>,
    ) -> Result<Self, failure::Error> {
        let props = Properties::decode(flags, bytes)?;
        let scalar =
            Properties::FLAG_DELIVERY_MODE | Properties::FLAG_PRIORITY | Properties::FLAG_TIMESTAMP;
        if flags & !scalar != 0
            && let Some(demand) = num::NonZero::new(bytes.len())
        {
            Ok(Self::Resident(Source {
                props,
                budget,
                demand,
            }))
        } else {
            Ok(Self::Empty(Properties {
                text: Text(packed::Records::new(Shared::<resident::State<'_>>::new())),
                delivery_mode: props.delivery_mode,
                priority: props.priority,
                timestamp: props.timestamp,
            }))
        }
    }
}

impl<'d> Source<'_, 'd> {
    pub(crate) const fn demand(&self) -> num::NonZero<usize> {
        self.demand
    }

    pub(crate) fn try_compact(
        self,
    ) -> Result<Properties<Shared<resident::State<'d>>, view::TableSpan>, hold::Error> {
        let text = self
            .props
            .text
            .0
            .try_copy(self.budget)
            .map_err(hold::Error::Resident)?;
        Ok(Properties {
            text: Text(text),
            delivery_mode: self.props.delivery_mode,
            priority: self.props.priority,
            timestamp: self.props.timestamp,
        })
    }
}
