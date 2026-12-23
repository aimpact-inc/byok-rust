//! Section 5 of the specification: the handshake, the activation and the revocation notice.

use std::mem;
use std::sync::Arc;

use p256::elliptic_curve::rand_core::CryptoRng;

use super::framing::{DirectionKeys, FrameKey, Transport};
use super::keys::{HostIdentity, HostKeys, PhoneId, PhoneKeys, identifier, trust_context};
use super::pairing::PairedHost;
use super::wire::{
    ClientConfirm, ClientHello, MaxFrames, Message, Millis, RevocationNotice, ServerActivate,
    ServerChallenge, ServerHello, Suite, TrustMode, V1,
};
use super::{Error, SUITE, TRUST_MODE, VERSION};
use crate::base64url::Base64;
use crate::crypto::{
    Kdf, Secret, length_prefix, mac, mac_matches, sha256, sign, signature_matches,
};
use crate::hpke::{P256PrivateKey, P256PublicKey};

/// How long a host waits for the answer to its challenge.
pub const MAX_CHALLENGE_AGE_MS: u64 = 30_000;

const HOST_AUTH_DOMAIN: &[u8] = b"byok-direct-host-auth-v1\n";
const SERVER_CONFIRM_DOMAIN: &[u8] = b"byok-direct-server-confirm-v1\n";
const CLIENT_CONFIRM_DOMAIN: &[u8] = b"byok-direct-client-confirm-v1\n";
const ACTIVATE_MAC_DOMAIN: &[u8] = b"byok-direct-activate-mac-v1\n";
const ACTIVATE_SIG_DOMAIN: &[u8] = b"byok-direct-activate-sig-v1\n";

identifier!(
    /// Chosen at random by the host for one handshake.
    SessionId,
    16
);

fn random<const N: usize>(rng: &mut impl CryptoRng) -> Base64<N> {
    let mut bytes = [0; N];
    rng.fill_bytes(&mut bytes);
    Base64(bytes)
}

/// The bytes that the phone signs.
fn hello_transcript(
    host: &HostIdentity,
    phone: &P256PublicKey,
    server_nonce: &Base64<32>,
    client_nonce: &Base64<32>,
    phone_ephemeral: &P256PublicKey,
) -> Vec<u8> {
    let trust = trust_context(host, phone);
    [
        b"byok-direct-ch-v1\n".as_slice(),
        &[VERSION],
        &length_prefix(SUITE.as_bytes()),
        SUITE.as_bytes(),
        &length_prefix(TRUST_MODE.as_bytes()),
        TRUST_MODE.as_bytes(),
        &length_prefix(&trust),
        &trust,
        host.id().as_bytes(),
        PhoneId::of(phone).as_bytes(),
        &server_nonce.0,
        &client_nonce.0,
        &phone_ephemeral.to_bytes(),
    ]
    .concat()
}

#[derive(Debug)]
struct SessionKeys {
    transcript: [u8; 32],
    server_confirm: Secret<32>,
    client_confirm: Secret<32>,
    host_activate: Secret<32>,
    directions: DirectionKeys,
}

impl SessionKeys {
    fn new(
        ours: &P256PrivateKey,
        theirs: &P256PublicKey,
        trust: &[u8; 32],
        hello: &[u8],
        session: SessionId,
        host_ephemeral: &P256PublicKey,
        max_frames: MaxFrames,
    ) -> Self {
        let transcript = sha256(&[
            b"byok-direct-hs-v1\n",
            hello,
            session.as_bytes(),
            &host_ephemeral.to_bytes(),
            &u32::from(max_frames).to_be_bytes(),
        ]);
        let mode = TRUST_MODE.as_bytes();
        let salt = sha256(&[
            b"byok-direct-kdf-salt-v1\n",
            &length_prefix(mode),
            mode,
            &length_prefix(trust),
            trust,
            &transcript,
        ]);
        let shared = ours.diffie_hellman(theirs);
        let kdf = Kdf::new(&salt, shared.raw_secret_bytes());
        let trust_hash = sha256(&[trust]);
        let info = |label: &str| {
            [
                b"byok-direct-kdf-v1\n".as_slice(),
                &length_prefix(label.as_bytes()),
                label.as_bytes(),
                &length_prefix(mode),
                mode,
                &trust_hash,
                &transcript,
            ]
            .concat()
        };
        Self {
            server_confirm: kdf.derive(&info("server-key-confirm")),
            client_confirm: kdf.derive(&info("client-key-confirm")),
            host_activate: kdf.derive(&info("host-activate")),
            directions: DirectionKeys {
                phone_to_host: FrameKey {
                    key: kdf.derive(&info("key-p2h")),
                    iv_prefix: kdf.derive(&info("iv-p2h")),
                },
                host_to_phone: FrameKey {
                    key: kdf.derive(&info("key-h2p")),
                    iv_prefix: kdf.derive(&info("iv-h2p")),
                },
            },
            transcript,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Nonces {
    server: Base64<32>,
    client: Base64<32>,
}

/// What a revocation notice is bound to.
#[derive(Clone, Copy, Debug)]
enum Binding {
    Handshake(Nonces),
    Session(SessionId),
}

impl Binding {
    fn signing_input(&self, host: &HostIdentity, phone: PhoneId, revoked_at: Millis) -> Vec<u8> {
        let (domain, bound): (&[u8], Vec<u8>) = match self {
            Self::Handshake(nonces) => (
                b"byok-direct-revoke-hs-v1\n",
                [nonces.server.0, nonces.client.0].concat(),
            ),
            Self::Session(session) => {
                (b"byok-direct-revoke-sess-v1\n", session.as_bytes().to_vec())
            }
        };
        [
            domain,
            host.id().as_bytes(),
            phone.as_bytes(),
            &bound,
            &revoked_at.to_be_bytes(),
        ]
        .concat()
    }
}

fn revocation_notice(
    keys: &HostKeys,
    phone_id: PhoneId,
    binding: &Binding,
    revoked_at_ms: Millis,
) -> String {
    let v = V1;
    let host_key_id = keys.identity().id();
    let signed = binding.signing_input(keys.identity(), phone_id, revoked_at_ms);
    let host_revocation_sig = sign(&keys.signing, &[&signed]);
    Message::RevocationNotice(match *binding {
        Binding::Handshake(nonces) => RevocationNotice::Handshake {
            v,
            host_key_id,
            phone_id,
            server_nonce: nonces.server,
            client_nonce: nonces.client,
            revoked_at_ms,
            host_revocation_sig,
        },
        Binding::Session(session_id) => RevocationNotice::Session {
            v,
            host_key_id,
            phone_id,
            session_id,
            revoked_at_ms,
            host_revocation_sig,
        },
    })
    .encode()
}

/// Returns the time of the revocation if the notice is signed by `host` for exactly `expected`.
fn checked_notice(
    notice: &RevocationNotice,
    host: &HostIdentity,
    phone: PhoneId,
    expected: &Binding,
) -> Result<u64, Error> {
    let (host_key_id, phone_id, revoked_at, signature, bound) = match (notice, expected) {
        (
            RevocationNotice::Handshake {
                host_key_id,
                phone_id,
                server_nonce,
                client_nonce,
                revoked_at_ms,
                host_revocation_sig,
                ..
            },
            Binding::Handshake(nonces),
        ) => (
            host_key_id,
            phone_id,
            revoked_at_ms,
            host_revocation_sig,
            nonces.server == *server_nonce && nonces.client == *client_nonce,
        ),
        (
            RevocationNotice::Session {
                host_key_id,
                phone_id,
                session_id,
                revoked_at_ms,
                host_revocation_sig,
                ..
            },
            Binding::Session(session),
        ) => (
            host_key_id,
            phone_id,
            revoked_at_ms,
            host_revocation_sig,
            session == session_id,
        ),
        (RevocationNotice::Handshake { .. }, Binding::Session(_))
        | (RevocationNotice::Session { .. }, Binding::Handshake(_)) => {
            return Err(Error::HandshakeRejected);
        }
    };
    let signed = expected.signing_input(host, phone, *revoked_at);
    if bound
        && *host_key_id == host.id()
        && *phone_id == phone
        && signature_matches(host.signing_key(), &[&signed], signature)
    {
        Ok(revoked_at.get())
    } else {
        Err(Error::HandshakeRejected)
    }
}

/// What the store of the host says about a phone.
#[derive(Clone, Debug)]
pub enum PhoneStatus {
    Unknown,
    Active {
        signing_key: P256PublicKey,
    },
    Revoked {
        /// Without it, the key that the phone sends is used if it hashes to the phone ID.
        signing_key: Option<P256PublicKey>,
        revoked_at_ms: u64,
    },
}

/// The message to send back for a client hello.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum HelloAnswer {
    ServerHello(String),
    /// The phone proved its key but is revoked. The session is closed.
    RevocationNotice(String),
}

/// The outcome of the atomic step in which the caller registers the session and checks the
/// revocation of the phone.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FenceResult {
    Registered,
    /// The phone was revoked after the lookup.
    Revoked {
        revoked_at_ms: u64,
    },
    Refused,
}

/// The message to send back for a client confirm.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ConfirmAnswer {
    ServerActivate(String),
    /// The phone is revoked. The session is closed.
    RevocationNotice(String),
}

/// The host side of one connection.
///
/// The order is `new`, `receive_hello`, `answer_hello`, `receive_confirm`, `activate`. A step out
/// of order or a rejected message closes the session, and a closed session stays closed.
#[derive(Debug)]
pub struct HostSession {
    keys: Arc<HostKeys>,
    state: HostState,
}

#[derive(Debug)]
enum HostState {
    AwaitingHello {
        server_nonce: Base64<32>,
        issued_at: Millis,
    },
    AwaitingLookup {
        server_nonce: Base64<32>,
        hello: Box<ClientHello>,
    },
    AwaitingConfirm(Box<HostHandshake>),
    /// The phone has the keys. Nothing is sent before the caller has registered the session.
    AwaitingRegistration(Box<HostHandshake>),
    Active {
        transport: Box<Transport>,
        phone: PhoneId,
        session: SessionId,
    },
    Closed,
}

#[derive(Debug)]
struct HostHandshake {
    session: SessionId,
    phone: PhoneId,
    nonces: Nonces,
    max_frames: MaxFrames,
    keys: SessionKeys,
}

impl HostSession {
    /// Returns the session and the challenge to send.
    pub fn new(
        keys: Arc<HostKeys>,
        now_ms: u64,
        rng: &mut impl CryptoRng,
    ) -> Result<(Self, String), Error> {
        let issued_at = Millis::try_from(now_ms)?;
        let server_nonce = random(rng);
        let challenge = Message::ServerChallenge(ServerChallenge {
            v: V1,
            suite: Suite::V1,
            host_key_id: keys.identity().id(),
            server_nonce,
            issued_at_ms: issued_at,
        });
        let state = HostState::AwaitingHello {
            server_nonce,
            issued_at,
        };
        Ok((Self { keys, state }, challenge.encode()))
    }

    /// Returns the phone that the message claims to come from, for the lookup. Nothing is proven
    /// yet.
    pub fn receive_hello(&mut self, message: &str, now_ms: u64) -> Result<PhoneId, Error> {
        let HostState::AwaitingHello {
            server_nonce,
            issued_at,
        } = self.take()
        else {
            return Err(Error::HandshakeRejected);
        };
        let Some(Message::ClientHello(hello)) = Message::decode(message) else {
            return Err(Error::HandshakeRejected);
        };
        let fresh = now_ms
            .checked_sub(issued_at.get())
            .is_some_and(|age| age <= MAX_CHALLENGE_AGE_MS);
        if !fresh || hello.host_key_id != self.keys.identity().id() {
            return Err(Error::HandshakeRejected);
        }
        let phone = hello.phone_id;
        self.state = HostState::AwaitingLookup {
            server_nonce,
            hello,
        };
        Ok(phone)
    }

    /// Checks the proof of the phone against the key that the lookup found.
    pub fn answer_hello(
        &mut self,
        phone: PhoneStatus,
        max_frames_per_key: u32,
        rng: &mut impl CryptoRng,
    ) -> Result<HelloAnswer, Error> {
        let HostState::AwaitingLookup {
            server_nonce,
            hello,
        } = self.take()
        else {
            return Err(Error::HandshakeRejected);
        };
        let max_frames = MaxFrames::try_from(max_frames_per_key)?;
        let (phone_key, revoked_at) = match phone {
            PhoneStatus::Unknown => (None, None),
            PhoneStatus::Active { signing_key } => (Some(signing_key), None),
            PhoneStatus::Revoked {
                signing_key,
                revoked_at_ms,
            } => (
                signing_key.or(hello.phone_sign_public_key),
                Some(Millis::try_from(revoked_at_ms)?),
            ),
        };
        let phone_key = phone_key.ok_or(Error::HandshakeRejected)?;
        let host = self.keys.identity();
        let transcript = hello_transcript(
            host,
            &phone_key,
            &server_nonce,
            &hello.client_nonce,
            &hello.phone_eph_pub,
        );
        if PhoneId::of(&phone_key) != hello.phone_id
            || !signature_matches(&phone_key, &[&transcript], &hello.phone_auth_sig)
        {
            return Err(Error::HandshakeRejected);
        }
        let nonces = Nonces {
            server: server_nonce,
            client: hello.client_nonce,
        };
        // Only a phone that proved its key learns that it is revoked.
        if let Some(revoked_at) = revoked_at {
            let binding = Binding::Handshake(nonces);
            let notice = revocation_notice(&self.keys, hello.phone_id, &binding, revoked_at);
            return Ok(HelloAnswer::RevocationNotice(notice));
        }

        let ephemeral = P256PrivateKey::generate(rng);
        let host_eph_pub = ephemeral.public_key();
        let session = SessionId(random(rng));
        let keys = SessionKeys::new(
            &ephemeral,
            &hello.phone_eph_pub,
            &trust_context(host, &phone_key),
            &transcript,
            session,
            &host_eph_pub,
            max_frames,
        );
        let answer = Message::ServerHello(Box::new(ServerHello {
            v: V1,
            suite: Suite::V1,
            trust_mode: TrustMode::QrPinned,
            session_id: session,
            host_key_id: host.id(),
            phone_id: hello.phone_id,
            host_eph_pub,
            server_nonce,
            client_nonce: hello.client_nonce,
            max_frames_per_key: max_frames,
            host_auth_sig: sign(&self.keys.signing, &[HOST_AUTH_DOMAIN, &keys.transcript]),
            server_key_confirm: mac(
                &keys.server_confirm,
                &[SERVER_CONFIRM_DOMAIN, &keys.transcript],
            ),
        }));
        self.state = HostState::AwaitingConfirm(Box::new(HostHandshake {
            session,
            phone: hello.phone_id,
            nonces,
            max_frames,
            keys,
        }));
        Ok(HelloAnswer::ServerHello(answer.encode()))
    }

    /// Checks that the phone has the session keys.
    ///
    /// The caller now registers the session and checks the revocation of the phone in one atomic
    /// step, and passes the result to `activate`.
    pub fn receive_confirm(&mut self, message: &str) -> Result<SessionId, Error> {
        let HostState::AwaitingConfirm(handshake) = self.take() else {
            return Err(Error::HandshakeRejected);
        };
        let Some(Message::ClientConfirm(confirm)) = Message::decode(message) else {
            return Err(Error::HandshakeRejected);
        };
        let session = handshake.session;
        if confirm.session_id != session
            || !mac_matches(
                &handshake.keys.client_confirm,
                &[CLIENT_CONFIRM_DOMAIN, &handshake.keys.transcript],
                &confirm.client_key_confirm,
            )
        {
            return Err(Error::HandshakeRejected);
        }
        self.state = HostState::AwaitingRegistration(handshake);
        Ok(session)
    }

    /// Opens the session if the caller registered it. Every other result closes it.
    pub fn activate(&mut self, fence: FenceResult) -> Result<ConfirmAnswer, Error> {
        let HostState::AwaitingRegistration(handshake) = self.take() else {
            return Err(Error::HandshakeRejected);
        };
        match fence {
            FenceResult::Registered => {}
            FenceResult::Revoked { revoked_at_ms } => {
                let revoked_at = Millis::try_from(revoked_at_ms)?;
                let binding = Binding::Handshake(handshake.nonces);
                let notice = revocation_notice(&self.keys, handshake.phone, &binding, revoked_at);
                return Ok(ConfirmAnswer::RevocationNotice(notice));
            }
            FenceResult::Refused => return Err(Error::HandshakeRejected),
        }
        let session = handshake.session;
        let keys = &handshake.keys;
        let activate = Message::ServerActivate(ServerActivate {
            v: V1,
            session_id: session,
            host_activate_mac: mac(
                &keys.host_activate,
                &[ACTIVATE_MAC_DOMAIN, &keys.transcript, session.as_bytes()],
            ),
            host_activate_sig: sign(
                &self.keys.signing,
                &[ACTIVATE_SIG_DOMAIN, &keys.transcript, session.as_bytes()],
            ),
        });
        self.state = HostState::Active {
            transport: Box::new(Transport::for_host(
                session,
                handshake.max_frames.into(),
                &keys.directions,
            )),
            phone: handshake.phone,
            session,
        };
        Ok(ConfirmAnswer::ServerActivate(activate.encode()))
    }

    /// Closes the session and returns the signed notice to send. Before the phone has proven its
    /// key there is nobody to tell, and this fails.
    pub fn revoke(&mut self, revoked_at_ms: u64) -> Result<String, Error> {
        let revoked_at = Millis::try_from(revoked_at_ms)?;
        let (phone, binding) = match &self.state {
            HostState::AwaitingConfirm(handshake) | HostState::AwaitingRegistration(handshake) => {
                (handshake.phone, Binding::Handshake(handshake.nonces))
            }
            HostState::Active { phone, session, .. } => (*phone, Binding::Session(*session)),
            HostState::AwaitingHello { .. }
            | HostState::AwaitingLookup { .. }
            | HostState::Closed => return Err(Error::NotActive),
        };
        self.close();
        Ok(revocation_notice(&self.keys, phone, &binding, revoked_at))
    }

    pub fn seal_frame(&mut self, plaintext: &[u8]) -> Result<Vec<u8>, Error> {
        self.transport()?.seal(plaintext)
    }

    /// Frames open in the order they were sealed. A refused frame does not move the order.
    pub fn open_frame(&mut self, frame: &[u8]) -> Result<Vec<u8>, Error> {
        self.transport()?.open(frame)
    }

    pub fn is_active(&self) -> bool {
        matches!(self.state, HostState::Active { .. })
    }

    /// Wipes every key of the session.
    pub fn close(&mut self) {
        self.state = HostState::Closed;
    }

    fn transport(&mut self) -> Result<&mut Transport, Error> {
        if let HostState::Active { transport, .. } = &mut self.state {
            Ok(transport)
        } else {
            Err(Error::NotActive)
        }
    }

    /// Leaves the session closed, so that every early return of a step is final.
    fn take(&mut self) -> HostState {
        mem::replace(&mut self.state, HostState::Closed)
    }
}

/// What the answer to a client hello means for the phone.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ServerAnswer {
    /// The client confirm to send.
    Confirm(String),
    /// The host revoked this phone. The caller deletes the pairing. The session is closed.
    Revoked { revoked_at_ms: u64 },
}

/// The phone side of one connection.
///
/// The order is `new`, `receive_challenge`, `receive_answer`, `receive_activation`. A rejected
/// message leaves the session as it was, so a forged one cannot end a handshake.
#[derive(Debug)]
pub struct PhoneSession {
    host: HostIdentity,
    keys: Arc<PhoneKeys>,
    state: PhoneState,
}

#[derive(Debug)]
enum PhoneState {
    AwaitingChallenge,
    AwaitingAnswer(Box<PhoneHello>),
    AwaitingActivation(Box<PhoneHandshake>),
    Active {
        transport: Box<Transport>,
        session: SessionId,
    },
    Closed,
}

#[derive(Debug)]
struct PhoneHello {
    nonces: Nonces,
    ephemeral: P256PrivateKey,
    transcript: Vec<u8>,
}

#[derive(Debug)]
struct PhoneHandshake {
    session: SessionId,
    nonces: Nonces,
    max_frames: MaxFrames,
    keys: SessionKeys,
}

impl PhoneSession {
    pub fn new(host: &PairedHost, keys: Arc<PhoneKeys>) -> Result<Self, Error> {
        if host.phone_id() != keys.id() {
            return Err(Error::InvalidInput);
        }
        Ok(Self {
            host: host.host().clone(),
            keys,
            state: PhoneState::AwaitingChallenge,
        })
    }

    /// Returns the client hello to send. With `include_signing_key`, a host that kept only the ID
    /// of a revoked phone can still check the proof and send a notice.
    pub fn receive_challenge(
        &mut self,
        message: &str,
        include_signing_key: bool,
        rng: &mut impl CryptoRng,
    ) -> Result<String, Error> {
        let PhoneState::AwaitingChallenge = self.state else {
            return Err(Error::NotActive);
        };
        let Some(Message::ServerChallenge(challenge)) = Message::decode(message) else {
            return Err(Error::HandshakeRejected);
        };
        if challenge.host_key_id != self.host.id() {
            return Err(Error::HandshakeRejected);
        }
        let ephemeral = P256PrivateKey::generate(rng);
        let phone_eph_pub = ephemeral.public_key();
        let nonces = Nonces {
            server: challenge.server_nonce,
            client: random(rng),
        };
        let transcript = hello_transcript(
            &self.host,
            &self.keys.public,
            &nonces.server,
            &nonces.client,
            &phone_eph_pub,
        );
        let hello = Message::ClientHello(Box::new(ClientHello {
            v: V1,
            suite: Suite::V1,
            trust_mode: TrustMode::QrPinned,
            host_key_id: self.host.id(),
            phone_id: self.keys.id(),
            phone_eph_pub,
            client_nonce: nonces.client,
            phone_auth_sig: sign(&self.keys.signing, &[&transcript]),
            phone_sign_public_key: include_signing_key.then(|| self.keys.public.clone()),
        }));
        self.state = PhoneState::AwaitingAnswer(Box::new(PhoneHello {
            nonces,
            ephemeral,
            transcript,
        }));
        Ok(hello.encode())
    }

    /// Takes the server hello or the revocation notice that answers the client hello.
    pub fn receive_answer(&mut self, message: &str) -> Result<ServerAnswer, Error> {
        let PhoneState::AwaitingAnswer(hello) = &self.state else {
            return Err(Error::NotActive);
        };
        let nonces = hello.nonces;
        let answer = match Message::decode(message) {
            Some(Message::ServerHello(answer)) => answer,
            Some(Message::RevocationNotice(notice)) => {
                let expected = Binding::Handshake(nonces);
                let revoked_at_ms = checked_notice(&notice, &self.host, self.keys.id(), &expected)?;
                self.close();
                return Ok(ServerAnswer::Revoked { revoked_at_ms });
            }
            _ => return Err(Error::HandshakeRejected),
        };
        let answered = Nonces {
            server: answer.server_nonce,
            client: answer.client_nonce,
        };
        if answer.host_key_id != self.host.id()
            || answer.phone_id != self.keys.id()
            || answered != nonces
        {
            return Err(Error::HandshakeRejected);
        }
        let keys = SessionKeys::new(
            &hello.ephemeral,
            &answer.host_eph_pub,
            &trust_context(&self.host, &self.keys.public),
            &hello.transcript,
            answer.session_id,
            &answer.host_eph_pub,
            answer.max_frames_per_key,
        );
        if !signature_matches(
            self.host.signing_key(),
            &[HOST_AUTH_DOMAIN, &keys.transcript],
            &answer.host_auth_sig,
        ) || !mac_matches(
            &keys.server_confirm,
            &[SERVER_CONFIRM_DOMAIN, &keys.transcript],
            &answer.server_key_confirm,
        ) {
            return Err(Error::HandshakeRejected);
        }
        let confirm = Message::ClientConfirm(ClientConfirm {
            v: V1,
            session_id: answer.session_id,
            client_key_confirm: mac(
                &keys.client_confirm,
                &[CLIENT_CONFIRM_DOMAIN, &keys.transcript],
            ),
        });
        self.state = PhoneState::AwaitingActivation(Box::new(PhoneHandshake {
            session: answer.session_id,
            nonces,
            max_frames: answer.max_frames_per_key,
            keys,
        }));
        Ok(ServerAnswer::Confirm(confirm.encode()))
    }

    /// Opens the session.
    pub fn receive_activation(&mut self, message: &str) -> Result<(), Error> {
        let PhoneState::AwaitingActivation(handshake) = &self.state else {
            return Err(Error::NotActive);
        };
        let Some(Message::ServerActivate(activate)) = Message::decode(message) else {
            return Err(Error::HandshakeRejected);
        };
        let session = handshake.session;
        let keys = &handshake.keys;
        if activate.session_id != session
            || !mac_matches(
                &keys.host_activate,
                &[ACTIVATE_MAC_DOMAIN, &keys.transcript, session.as_bytes()],
                &activate.host_activate_mac,
            )
            || !signature_matches(
                self.host.signing_key(),
                &[ACTIVATE_SIG_DOMAIN, &keys.transcript, session.as_bytes()],
                &activate.host_activate_sig,
            )
        {
            return Err(Error::HandshakeRejected);
        }
        let transport =
            Transport::for_phone(session, handshake.max_frames.into(), &keys.directions);
        self.state = PhoneState::Active {
            transport: Box::new(transport),
            session,
        };
        Ok(())
    }

    /// Checks a notice that arrives after the server hello, closes the session and returns the
    /// time of the revocation. The caller deletes the pairing.
    pub fn receive_revocation(&mut self, message: &str) -> Result<u64, Error> {
        let (session, nonces) = match &self.state {
            PhoneState::AwaitingActivation(handshake) => {
                (handshake.session, Some(handshake.nonces))
            }
            PhoneState::Active { session, .. } => (*session, None),
            PhoneState::AwaitingChallenge | PhoneState::AwaitingAnswer(_) | PhoneState::Closed => {
                return Err(Error::NotActive);
            }
        };
        let Some(Message::RevocationNotice(notice)) = Message::decode(message) else {
            return Err(Error::HandshakeRejected);
        };
        // The host may have activated already when the phone still waits for the activation.
        let expected = match (&notice, nonces) {
            (RevocationNotice::Handshake { .. }, Some(nonces)) => Binding::Handshake(nonces),
            _ => Binding::Session(session),
        };
        let revoked_at = checked_notice(&notice, &self.host, self.keys.id(), &expected)?;
        self.close();
        Ok(revoked_at)
    }

    pub fn seal_frame(&mut self, plaintext: &[u8]) -> Result<Vec<u8>, Error> {
        self.transport()?.seal(plaintext)
    }

    /// Frames open in the order they were sealed. A refused frame does not move the order.
    pub fn open_frame(&mut self, frame: &[u8]) -> Result<Vec<u8>, Error> {
        self.transport()?.open(frame)
    }

    pub fn is_active(&self) -> bool {
        matches!(self.state, PhoneState::Active { .. })
    }

    /// Wipes every key of the session.
    pub fn close(&mut self) {
        self.state = PhoneState::Closed;
    }

    fn transport(&mut self) -> Result<&mut Transport, Error> {
        if let PhoneState::Active { transport, .. } = &mut self.state {
            Ok(transport)
        } else {
            Err(Error::NotActive)
        }
    }
}
