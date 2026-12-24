//! What a coordinator makes of the messages of a device. The real one reads them from the wire.

use byok_kernel::device::{self, Message};
use byok_kernel::{Digest, InstallationId, attempt};

/// `None` for a message to the product.
pub fn command(message: Message, by: InstallationId) -> Option<attempt::Command> {
    Some(match message {
        Message::Claim { executor } => attempt::Command::Claim { by, executor },
        Message::Start => attempt::Command::Start { by },
        Message::Say(_) => return None,
        Message::Settle {
            executor,
            report: sent,
            ..
        } => attempt::Command::Settle {
            by,
            executor,
            report: report(sent),
        },
    })
}

/// The digest is that of the coordinator. Every completion has the same one here.
pub fn report(sent: device::Report) -> attempt::Report {
    match sent {
        device::Report::Completed => attempt::Report::Completed {
            result: Digest::new("sha256:a").unwrap(),
        },
        device::Report::Failed { reason, retryable } => {
            attempt::Report::Failed { reason, retryable }
        }
        device::Report::Declined { reason, retryable } => {
            attempt::Report::Declined { reason, retryable }
        }
        device::Report::Cancelled => attempt::Report::Cancelled,
        device::Report::Interrupted => attempt::Report::Interrupted,
    }
}
