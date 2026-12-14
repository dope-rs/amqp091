use std::{mem, num};

use crate::RouteId;
use crate::failure;
use crate::failure::wire::Fault;
use crate::protocol::topology::records::queue;
use crate::state::channels;

#[derive(Clone, Copy)]
pub(crate) enum Node<'c, 'd, const ID: u8> {
    Open {
        after: Option<channels::Index<'c, ID>>,
        root: Option<channels::Lease<'d, ID>>,
    },
    Select {
        after: channels::Index<'c, ID>,
        lease: channels::Lease<'d, ID>,
        root: channels::Lease<'d, ID>,
    },
    Qos {
        after: channels::Index<'c, ID>,
        lease: channels::Lease<'d, ID>,
        root: channels::Lease<'d, ID>,
    },
    Exchange {
        index: usize,
        root: channels::Lease<'d, ID>,
    },
    Queue {
        after: Option<queue::Cursor<'d, ID>>,
        root: channels::Lease<'d, ID>,
    },
    QueueBind {
        index: usize,
        root: channels::Lease<'d, ID>,
    },
    ExchangeBind {
        index: usize,
        root: channels::Lease<'d, ID>,
    },
    Current {
        after: Option<channels::Index<'c, ID>>,
        root: channels::Lease<'d, ID>,
    },
    Reopen {
        after: channels::Index<'c, ID>,
        root: channels::Lease<'d, ID>,
    },
    QueueCurrent {
        after: channels::Index<'c, ID>,
        lease: channels::Lease<'d, ID>,
        root: channels::Lease<'d, ID>,
    },
    Consumer {
        after: channels::Index<'c, ID>,
        lease: channels::Lease<'d, ID>,
        item: Option<usize>,
        root: channels::Lease<'d, ID>,
    },
    Done,
}

#[derive(Clone, Copy)]
pub(crate) enum Status<'c, 'd, const ID: u8> {
    Idle,
    Runnable {
        target: RouteId<'d, ID>,
        node: Node<'c, 'd, ID>,
    },
    Waiting {
        target: RouteId<'d, ID>,
        lease: channels::Lease<'d, ID>,
        node: Node<'c, 'd, ID>,
    },
}

pub(crate) struct Recovery<'c, 'd, const ID: u8> {
    pub(crate) status: Status<'c, 'd, ID>,
}

impl<'d, const ID: u8> Recovery<'_, 'd, ID> {
    pub(crate) const fn new() -> Self {
        Self {
            status: Status::Idle,
        }
    }

    pub(crate) fn start(&mut self, target: RouteId<'d, ID>) {
        self.status = Status::Runnable {
            target,
            node: Node::Open {
                after: None,
                root: None,
            },
        };
    }

    pub(crate) fn reset(&mut self) {
        self.status = Status::Idle;
    }

    pub(crate) const fn target(&self) -> Option<RouteId<'d, ID>> {
        match self.status {
            Status::Idle => None,
            Status::Runnable { target, .. } | Status::Waiting { target, .. } => Some(target),
        }
    }

    pub(crate) const fn runnable(&self) -> Option<RouteId<'d, ID>> {
        match self.status {
            Status::Runnable { target, .. } => Some(target),
            Status::Idle | Status::Waiting { .. } => None,
        }
    }

    pub(crate) fn resume(&mut self, lease: channels::Lease<'d, ID>) -> Result<(), failure::Error> {
        match self.status {
            Status::Waiting {
                target,
                lease: expected,
                node,
            } if expected == lease => {
                self.status = Status::Runnable { target, node };
                Ok(())
            }
            Status::Waiting {
                lease: expected, ..
            } => Err(failure::Error::Protocol(Fault::ReplayResponse {
                expected: Some(num::NonZero::from(expected)),
                actual: num::NonZero::from(lease),
            })),
            Status::Idle | Status::Runnable { .. } => {
                Err(failure::Error::Protocol(Fault::ReplayResponse {
                    expected: None,
                    actual: num::NonZero::from(lease),
                }))
            }
        }
    }
}

const _: () = assert!(mem::size_of::<Recovery<'_, '_, 0>>() == 8 * mem::size_of::<usize>());
const _: () = assert!(mem::align_of::<Recovery<'static, 'static, 0>>() == mem::align_of::<usize>());
