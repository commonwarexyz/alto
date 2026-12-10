//! Authenticated peer transport for validators.
//!
//! Peers authenticate each other with their SLH-DSA identity keys during the handshake, and every
//! later record carries a chained WOTS+C signature. There is no key exchange and no encryption:
//!
//! ```text
//!   dialer                                           listener
//!     |--- Syn (identity key, WOTS+C chain root, SLH-DSA sig) -->|
//!     |<-- SynAck (identity key, chain root, SLH-DSA sig) -------|
//!     |--- Ack (first WOTS+C chain signature) ------------------>|
//!     |<====== records: payload || chained WOTS+C signature ====>|
//! ```
//!
//! [Transport] adds the identity signer that peer discovery uses to sign its gossip.

use alto_types::{PrivateKey, PublicKey};
use commonware_cryptography::Signer as _;
use commonware_cryptography_slh_dsa::Signature;
use commonware_cryptography_wots_c::WotsCBlake3W16;
use commonware_p2p::authenticated::discovery;
use commonware_runtime::{Clock, Sink, Stream};
use commonware_stream::{
    wots_c::{Config, WotsCStream},
    Upgrader,
};
use rand::CryptoRng;
use std::{future::Future, time::Duration};

/// WOTS+C parameters of record signatures: BLAKE3 chains with `w = 16`.
pub type StreamVariant = WotsCBlake3W16;

type Inner = WotsCStream<PrivateKey, StreamVariant>;

/// Maximum clock skew between peers' handshake timestamps.
const SYNCHRONY_BOUND: Duration = Duration::from_secs(5);

/// Upgrades validator connections to hash-only WOTS+C streams.
#[derive(Clone)]
pub struct Transport {
    signer: PrivateKey,
    inner: Inner,
}

impl Transport {
    /// Creates a transport that authenticates as `signer`.
    pub fn new(signer: PrivateKey) -> Self {
        let inner = WotsCStream::new(
            signer.clone(),
            Config {
                synchrony_bound: SYNCHRONY_BOUND,
            },
        );
        Self { signer, inner }
    }
}

impl Upgrader for Transport {
    const MAX_SIZE: u32 = Inner::MAX_SIZE;

    type PublicKey = PublicKey;
    type Error = <Inner as Upgrader>::Error;
    type Sender<I: Stream, O: Sink> = <Inner as Upgrader>::Sender<I, O>;
    type Receiver<I: Stream, O: Sink> = <Inner as Upgrader>::Receiver<I, O>;

    fn public_key(&self) -> PublicKey {
        self.signer.public_key()
    }

    fn dial<C, I, O>(
        self,
        context: C,
        namespace: &[u8],
        max_message_size: u32,
        peer: PublicKey,
        stream: I,
        sink: O,
    ) -> impl Future<Output = Result<(Self::Sender<I, O>, Self::Receiver<I, O>), Self::Error>> + Send
    where
        C: Clock + CryptoRng,
        I: Stream,
        O: Sink,
    {
        self.inner
            .dial(context, namespace, max_message_size, peer, stream, sink)
    }

    fn listen<C, I, O, B, F>(
        self,
        context: C,
        namespace: &[u8],
        max_message_size: u32,
        bouncer: B,
        stream: I,
        sink: O,
    ) -> impl Future<
        Output = Result<(PublicKey, Self::Sender<I, O>, Self::Receiver<I, O>), Self::Error>,
    > + Send
    where
        C: Clock + CryptoRng,
        I: Stream,
        O: Sink,
        B: FnOnce(PublicKey) -> F + Send,
        F: Future<Output = bool> + Send,
    {
        self.inner
            .listen(context, namespace, max_message_size, bouncer, stream, sink)
    }
}

impl discovery::Upgrader for Transport {
    fn sign(&self, namespace: &[u8], message: &[u8]) -> Signature<alto_types::IdentityVariant> {
        self.signer.sign(namespace, message)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use alto_types::mocks;
    use commonware_cryptography::Verifier as _;
    use commonware_runtime::{deterministic, mocks::Channel, Runner as _, Supervisor as _};
    use commonware_stream::{Receiver as _, Sender as _};
    use futures::join;

    const NAMESPACE: &[u8] = b"_ALTO_P2P_TEST";

    #[test]
    fn peers_authenticate_and_exchange_signed_records() {
        deterministic::Runner::default().start(|context| async move {
            let dialer = Transport::new(mocks::private_key(0));
            let listener = Transport::new(mocks::private_key(1));
            let dialer_key = dialer.public_key();
            let listener_key = listener.public_key();

            let (dialer_sink, listener_stream) = Channel::init();
            let (listener_sink, dialer_stream) = Channel::init();
            let expected = dialer_key.clone();
            let (dialed, listened) = join!(
                dialer.dial(
                    context.child("dialer"),
                    NAMESPACE,
                    1024,
                    listener_key,
                    dialer_stream,
                    dialer_sink,
                ),
                listener.listen(
                    context.child("listener"),
                    NAMESPACE,
                    1024,
                    move |key| async move { key == expected },
                    listener_stream,
                    listener_sink,
                ),
            );
            let (mut dialer_tx, mut dialer_rx) = dialed.unwrap();
            let (authenticated, mut listener_tx, mut listener_rx) = listened.unwrap();
            assert_eq!(authenticated, dialer_key);

            dialer_tx.send(b"vote".as_slice()).await.unwrap();
            assert_eq!(
                listener_rx.recv().await.unwrap().coalesce().as_ref(),
                b"vote"
            );
            listener_tx.send(b"block".as_slice()).await.unwrap();
            assert_eq!(
                dialer_rx.recv().await.unwrap().coalesce().as_ref(),
                b"block"
            );
        });
    }

    #[test]
    fn listeners_reject_unknown_peers() {
        deterministic::Runner::default().start(|context| async move {
            let dialer = Transport::new(mocks::private_key(0));
            let listener = Transport::new(mocks::private_key(1));
            let listener_key = listener.public_key();

            let (dialer_sink, listener_stream) = Channel::init();
            let (listener_sink, dialer_stream) = Channel::init();
            let (_, listened) = join!(
                dialer.dial(
                    context.child("dialer"),
                    NAMESPACE,
                    1024,
                    listener_key,
                    dialer_stream,
                    dialer_sink,
                ),
                listener.listen(
                    context.child("listener"),
                    NAMESPACE,
                    1024,
                    |_| async { false },
                    listener_stream,
                    listener_sink,
                ),
            );
            assert!(listened.is_err());
        });
    }

    #[test]
    fn discovery_gossip_is_signed_by_the_identity_key() {
        let transport = Transport::new(mocks::private_key(0));
        let signature = discovery::Upgrader::sign(&transport, NAMESPACE, b"peer info");
        assert!(transport
            .public_key()
            .verify(NAMESPACE, b"peer info", &signature));
        assert!(!transport
            .public_key()
            .verify(NAMESPACE, b"other info", &signature));
    }
}
