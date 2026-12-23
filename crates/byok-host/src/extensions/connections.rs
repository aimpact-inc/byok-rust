//! Accounts in other systems, which tools and actions work with.
//!
//! The product signs in and keeps the credentials. The Host stores only the id of a connection, and
//! asks for the credential before every use, so that a connection that was taken back is worth
//! nothing for the next one.

use super::{Outcome, ToolError};
use crate::http::Failure;
use async_trait::async_trait;
use byok_kernel::TenantId;
use std::error::Error;
use std::fmt;
use zeroize::Zeroizing;

const REDACTED: &str = "[redacted]";

/// The custody of the credentials of one other system.
#[async_trait]
pub trait Connector: Send + Sync {
    /// The credential of a connection as it is now. `None` when the tenant has no such connection,
    /// or not any more. One id is one account for ever: whoever signs in to another account gets
    /// another id.
    async fn credential(
        &self,
        tenant: &TenantId,
        connection: &str,
    ) -> Result<Option<Credential>, Unavailable>;
}

/// The credentials cannot be read now. It has no cause, because the text of one could hold a
/// secret that nobody here knows. The connector logs it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("the credentials cannot be read now")]
pub struct Unavailable;

/// The secrets of one connection, by name.
pub struct Credential(Vec<(String, Zeroizing<String>)>);

impl fmt::Debug for Credential {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let names = self.0.iter().map(|(name, _)| name);
        f.debug_list().entries(names).finish()
    }
}

impl Credential {
    /// Each secret as it is used, such as an access token. Only a secret that is named here is kept
    /// out of texts.
    pub fn new(secrets: impl IntoIterator<Item = (String, String)>) -> Self {
        let secrets = secrets.into_iter();
        let mut secrets: Vec<_> = secrets
            .map(|(name, secret)| (name, Zeroizing::new(secret)))
            .collect();
        // A secret can be the start of another one.
        secrets.sort_by_key(|(_, secret)| std::cmp::Reverse(secret.len()));
        Self(secrets)
    }

    pub fn expose(&self, name: &str) -> Option<&str> {
        let found = self.0.iter().find(|(known, _)| known == name);
        found.map(|(_, secret)| secret.as_str())
    }

    fn hide(&self, text: String) -> String {
        let secrets = self.0.iter().filter(|(_, secret)| !secret.is_empty());
        secrets.fold(text, |text, (_, secret)| {
            text.replace(secret.as_str(), REDACTED)
        })
    }

    pub(super) fn hide_outcome(&self, outcome: Outcome) -> Outcome {
        match outcome {
            Outcome::Done { receipt } => Outcome::Done {
                receipt: self.hide(receipt),
            },
            Outcome::NotDone { why } => Outcome::NotDone {
                why: self.hide(why),
            },
            Outcome::Unknown { why } => Outcome::Unknown {
                why: self.hide(why),
            },
        }
    }

    pub(super) fn hide_answer(
        &self,
        answer: Result<String, ToolError>,
    ) -> Result<String, ToolError> {
        match answer {
            Ok(text) => Ok(self.hide(text)),
            Err(ToolError::Refused(why)) => Err(ToolError::Refused(self.hide(why))),
            Err(ToolError::Failed(failure)) => Err(ToolError::Failed(self.hide_failure(&*failure))),
        }
    }

    /// An HTTP client quotes the request in its errors, so only the text of all causes is kept.
    fn hide_failure(&self, failure: &(dyn Error + 'static)) -> Failure {
        let causes = std::iter::successors(Some(failure), |failure| (*failure).source());
        let causes: Vec<_> = causes.map(ToString::to_string).collect();
        self.hide(causes.join(": ")).into()
    }
}
