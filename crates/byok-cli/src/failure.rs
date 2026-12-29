//! What a person and a script learn from a command that did not work.

use byok_device::home::HomeError;
use byok_device::http::HttpError;
use byok_device::identity::IdentityError;
use byok_device::providers::ProviderError;
use byok_device::sealed::MemberError;
use byok_device::search::SearchError;
use byok_platform::key_store::KeyStoreError;
use std::fmt::Display;
use std::process::ExitCode;

/// Zero is a success, and [`EXIT_CODES`] tells people the same.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub(crate) enum Exit {
    Failed = 1,
    Usage = 2,
    NotPaired = 3,
    Refused = 4,
    Undecided = 5,
    Restart = 6,
}

pub(crate) const EXIT_CODES: &str = "\
Exit codes:
  0  Done
  1  Failed, and the same command will fail again
  2  Wrong arguments
  3  This device is not paired
  4  The Host refused the pairing code or revoked this device
  5  Not decided, so the same command may work later
  6  `byok run` lost track of an agent and stopped. Start it again";

impl From<Exit> for ExitCode {
    fn from(exit: Exit) -> Self {
        Self::from(exit as u8)
    }
}

#[derive(Debug)]
pub(crate) struct Failure {
    pub exit: Exit,
    pub text: String,
}

impl Failure {
    pub fn new(exit: Exit, text: impl Display) -> Self {
        Self {
            exit,
            text: text.to_string(),
        }
    }

    /// What the person can do about it.
    pub fn hint(mut self, hint: impl Display) -> Self {
        self.text = format!("{}. {hint}", self.text);
        self
    }

    /// For something that the open key store does not have. The one of the desktop and a file do not
    /// know of each other.
    pub fn maybe_in_another_store(self) -> Self {
        if cfg!(target_os = "linux") {
            self.hint(
                "If you gave --key-file before, name the same file here, and if you did not, \
                 leave it out",
            )
        } else {
            self
        }
    }
}

impl From<KeyStoreError> for Failure {
    fn from(error: KeyStoreError) -> Self {
        let exit = match error {
            KeyStoreError::TimedOut => Exit::Undecided,
            KeyStoreError::Unavailable(_)
            | KeyStoreError::NeedsUser
            | KeyStoreError::Refused(_)
            | KeyStoreError::Length
            | KeyStoreError::Name
            | KeyStoreError::System(_) => Exit::Failed,
        };
        Self::new(exit, error)
    }
}

impl From<HomeError> for Failure {
    fn from(error: HomeError) -> Self {
        match error {
            HomeError::Busy => Self::new(
                Exit::Undecided,
                "another byok process uses this device root",
            ),
            HomeError::Collision
            | HomeError::OtherTenant
            | HomeError::InvalidAgent
            | HomeError::Unsupported(_)
            | HomeError::InvalidRun
            | HomeError::NoSession
            | HomeError::Io(_) => Self::new(Exit::Failed, format!("the device root: {error}")),
        }
    }
}

impl From<ProviderError> for Failure {
    fn from(error: ProviderError) -> Self {
        let exit = match error {
            ProviderError::KeyStore(error) => return error.into(),
            ProviderError::Entry(ref name) => {
                let hint = format!(
                    "`byok provider set {name}` replaces it, and `byok provider remove {name}` removes it"
                );
                return Self::new(Exit::Failed, error).hint(hint);
            }
            ProviderError::BaseUrl(_)
            | ProviderError::Headers(_)
            | ProviderError::CaCert(_)
            | ProviderError::Temperature(_)
            | ProviderError::Tokens
            | ProviderError::Key
            | ProviderError::NothingToKeep
            | ProviderError::TooLong => Exit::Usage,
            ProviderError::Refused(_) | ProviderError::Index(_) | ProviderError::Random => {
                Exit::Failed
            }
        };
        Self::new(exit, error)
    }
}

impl From<SearchError> for Failure {
    fn from(error: SearchError) -> Self {
        let exit = match error {
            SearchError::KeyStore(error) => return error.into(),
            SearchError::Entry => {
                let hint =
                    "`byok search clear` removes it, or configure it again with `byok search`";
                return Self::new(Exit::Failed, error).hint(hint);
            }
            SearchError::Invalid(_)
            | SearchError::InvalidSlot(_)
            | SearchError::UnknownSlot(_)
            | SearchError::MissingChange(_)
            | SearchError::KeyRequired(_)
            | SearchError::NothingToKeep(_)
            | SearchError::Key
            | SearchError::TooLong => Exit::Usage,
            SearchError::MissingKey(_) | SearchError::Index(_) | SearchError::Random => {
                Exit::Failed
            }
        };
        Self::new(exit, error)
    }
}

impl From<MemberError> for Failure {
    fn from(error: MemberError) -> Self {
        if let MemberError::KeyStore(error) = error {
            return error.into();
        }
        Self::new(Exit::Failed, error)
    }
}

impl From<IdentityError> for Failure {
    fn from(error: IdentityError) -> Self {
        let exit = match error {
            IdentityError::KeyStore(error) => return error.into(),
            IdentityError::Entry => {
                let hint = "`byok pair` replaces it, and `byok unpair` removes it";
                return Self::new(Exit::Failed, error).hint(hint);
            }
            IdentityError::PairingElsewhere(ref origin) => {
                let hint = format!(
                    "Finish it with `byok pair {origin}`, or add --abandon-other if that address was wrong"
                );
                return Self::new(Exit::Failed, error).hint(hint);
            }
            IdentityError::Http(HttpError::ServerUrl(_)) => Exit::Usage,
            IdentityError::Unpaired => Exit::NotPaired,
            IdentityError::CodeRejected | IdentityError::Revoked => Exit::Refused,
            IdentityError::Http(HttpError::Network(_) | HttpError::Answer(_))
            | IdentityError::Answer(_)
            | IdentityError::Status { .. }
            | IdentityError::Refused { .. }
            | IdentityError::PairingBusy
            | IdentityError::PairingUnfinished
            | IdentityError::ShutDown => Exit::Undecided,
            IdentityError::Slot(_)
            | IdentityError::Homes(_)
            | IdentityError::Random
            | IdentityError::InstalledElsewhere(_)
            | IdentityError::Claim(_)
            | IdentityError::Canonical(_) => Exit::Failed,
        };
        Self::new(exit, error)
    }
}
