use crate::failure::{self, wire};
use crate::protocol::method::{self, conn};
use crate::state::channel::Phase;
use crate::state::channel::methods::{MethodKey, Methods};
use crate::state::conn::phase;

pub(super) fn connection_phase(phase: phase::Phase) -> wire::ConnPhase {
    match phase {
        phase::Phase::NeedsHello => wire::ConnPhase::Hello,
        phase::Phase::Start => wire::ConnPhase::Start,
        phase::Phase::Tune => wire::ConnPhase::Tune,
        phase::Phase::Open => wire::ConnPhase::Open,
        phase::Phase::Ready => wire::ConnPhase::Ready,
    }
}

pub(super) fn connection(
    kind: conn::Kind,
    phase: phase::Phase,
    receipt: phase::Phase,
    closing: bool,
    renewing: bool,
) -> Result<(), failure::Error> {
    let valid = match kind {
        conn::Kind::Start => phase == phase::Phase::Start,
        conn::Kind::Secure | conn::Kind::Tune => phase == phase::Phase::Tune,
        conn::Kind::Open => phase == phase::Phase::Open,
        conn::Kind::Close => matches!(
            phase,
            phase::Phase::Start | phase::Phase::Tune | phase::Phase::Open | phase::Phase::Ready
        ),
        conn::Kind::CloseOk => phase == phase::Phase::Ready && closing,
        conn::Kind::UpdateOk => phase == phase::Phase::Ready && renewing,
        conn::Kind::Blocked | conn::Kind::Unblocked => phase == phase::Phase::Ready,
    };
    if valid
        && (!matches!(
            kind,
            conn::Kind::Start | conn::Kind::Secure | conn::Kind::Tune | conn::Kind::Open
        ) || receipt == phase)
    {
        return Ok(());
    }
    let phase = if valid { receipt } else { phase };
    let method = match kind {
        conn::Kind::Start => wire::ConnMethod::Start,
        conn::Kind::Secure => wire::ConnMethod::Secure,
        conn::Kind::Tune => wire::ConnMethod::Tune,
        conn::Kind::Open => wire::ConnMethod::Open,
        conn::Kind::Close => wire::ConnMethod::Close,
        conn::Kind::CloseOk => wire::ConnMethod::CloseOk,
        conn::Kind::Blocked => wire::ConnMethod::Blocked,
        conn::Kind::Unblocked => wire::ConnMethod::Unblocked,
        conn::Kind::UpdateOk => wire::ConnMethod::UpdateOk,
    };
    Err(failure::Error::Protocol(wire::Fault::ConnMethod {
        method,
        phase: connection_phase(phase),
        closing,
    }))
}

fn fault(kind: method::Kind, phase: Phase, channel: u16) -> failure::Error {
    let phase = match phase {
        Phase::Closed => wire::ChanPhase::Closed,
        Phase::Opening => wire::ChanPhase::Opening,
        Phase::Open => wire::ChanPhase::Open,
        Phase::Closing => wire::ChanPhase::Closing,
    };
    failure::Error::Protocol(wire::Fault::ChanMethod {
        channel,
        method: kind,
        phase,
    })
}

pub(super) struct Gate<'a, 'c, 'b, 'd, const ID: u8> {
    pub(super) kind: method::Kind,
    pub(super) phase: Phase,
    pub(super) pending: Option<(MethodKey, method::Kind)>,
    pub(super) methods: &'a Methods<'c, 'b, 'd, ID>,
    pub(super) channel: u16,
}

impl<const ID: u8> Gate<'_, '_, '_, '_, ID> {
    pub(super) fn require(&self, valid: bool) -> Result<(), failure::Error> {
        if valid {
            Ok(())
        } else {
            Err(fault(self.kind, self.phase, self.channel))
        }
    }

    pub(super) fn reply(&self, valid: bool) -> Result<(), failure::Error> {
        self.require(valid)?;
        match self.pending {
            Some((owner, expected)) if self.kind.is_reply(expected) => {
                let (current, _) = self.methods.sent().unzip();
                if current != Some(owner) {
                    return Err(failure::Error::Protocol(wire::Fault::MethodOrder {
                        expected: owner.into(),
                        actual: current.map(Into::into),
                    }));
                }
                Ok(())
            }
            expected => Err(failure::Error::Protocol(wire::Fault::ChanResponse {
                channel: self.channel,
                expected: expected.unzip().1,
                actual: self.kind,
            })),
        }
    }
}
