use crate::lane::query;
use std::{cell, collections, num, rc};

/// what the app has said without a question
pub(crate) enum Word {
    Settle(u16, num::NonZeroU64, query::Settle),
    /// a `Channel` was dropped
    Left(query::Number),
}

pub(crate) struct Batch {
    pub closed: cell::OnceCell<u16>,
    pub queue: cell::RefCell<collections::VecDeque<Word>>,
    flows: cell::RefCell<Vec<Option<u32>>>,
    pub awake: cell::Cell<Option<u32>>,
    pub waiting: cell::Cell<usize>,
}

impl Batch {
    fn new() -> Self {
        use crate::lane::query::DEPTH;
        Self {
            closed: cell::OnceCell::new(),
            queue: cell::RefCell::new(collections::VecDeque::with_capacity(DEPTH)),
            flows: cell::RefCell::new(Vec::new()),
            awake: cell::Cell::new(None),
            waiting: cell::Cell::new(0),
        }
    }

    pub(super) fn start(&self, at: u16, life: u32) {
        let mut flows = self.flows.borrow_mut();
        let at = usize::from(at);
        if at >= flows.len() {
            flows.resize(at + 1, None);
        }
        flows[at] = Some(life);
    }

    pub(super) fn stop(&self, at: u16) {
        self.flows.borrow_mut()[usize::from(at)] = None;
    }

    pub(super) fn end(&self) {
        self.awake.set(None);
        self.flows.borrow_mut().clear();
        self.queue.borrow_mut().clear();
    }

    pub(crate) fn credit(&self, n: query::Number) {
        if self.awake.get() != Some(n.life)
            && self.flows.borrow().get(usize::from(n.at)) == Some(&Some(n.life))
        {
            self.awake.set(Some(n.life));
        }
    }
}

#[derive(Clone)]
pub struct Limits {
    pub channels: u16,
    pub frame: usize,
    pub beat: u16,
    pub(crate) batch: rc::Rc<Batch>,
}

impl Limits {
    pub(super) fn new() -> Self {
        use crate::wire::FRAME;
        Self {
            channels: u16::MAX,
            frame: FRAME,
            beat: 0,
            batch: rc::Rc::new(Batch::new()),
        }
    }

    pub(crate) fn settle(&self, e: crate::Error) -> crate::Error {
        use crate::Fault;
        use dope_manifold::desk::Miss;
        match e {
            crate::Error::Fault(Fault::Miss(Miss::Lost))
                if let Some(&code) = self.batch.closed.get() =>
            {
                Fault::Closed(code).into()
            }
            _ => e,
        }
    }
}
