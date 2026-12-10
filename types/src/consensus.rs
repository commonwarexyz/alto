use crate::NAMESPACE;
use commonware_consensus::simplex::{
    scheme::{wots_c, Namespace, Scheme as SimplexScheme},
    types::{
        Activity as CActivity, Context as CContext, Finalization as CFinalization,
        Notarization as CNotarization,
    },
};
use commonware_cryptography::{blake3::Digest, certificate::Verifier as CertificateVerifier};
use commonware_cryptography_slh_dsa::SlhDsaBlake3_128s;
use commonware_cryptography_wots_c::{
    consensus::{Epoch2p16Roots64, EpochConfig, EpochRegistration, EpochRoots, EpochTree},
    Label, WotsCBlake3W256, LABEL_LEN, SEED_LEN,
};
use commonware_utils::{ordered::BiMap, union_unique};

/// WOTS+C parameters of consensus votes: BLAKE3 chains with `w = 256` (272-byte signatures).
pub type ConsensusVariant = WotsCBlake3W256;

/// Geometry of each validator's vote tree: 65,536 views split across 64 Merkle roots.
pub type ConsensusEpoch = Epoch2p16Roots64;

/// Consensus WOTS+C votes and certificates.
///
/// Each validator signs votes with one-time WOTS+C keys committed by its registered [Roots].
/// Its SLH-DSA identity key signs only the [Registration] of those roots.
pub type ConsensusScheme = wots_c::Scheme<PublicKey, ConsensusVariant, ConsensusEpoch>;

/// A validator's published vote tree roots for [crate::EPOCH].
pub type Roots = EpochRoots<ConsensusVariant, ConsensusEpoch>;

/// A validator's [Roots], signed by its identity key under [registration_namespace].
pub type Registration = EpochRegistration<PublicKey, ConsensusVariant, ConsensusEpoch>;

/// A validator's secret vote tree.
pub type Tree = EpochTree<ConsensusVariant, ConsensusEpoch>;

/// First view covered by every validator's vote tree.
pub const FIRST_VIEW: u64 = 0;

/// Last view any validator can vote in. A network stalls once it reaches the next view.
pub const LAST_VIEW: u64 = FIRST_VIEW + ConsensusEpoch::VIEWS as u64 - 1;

/// Length of an encoded [TreeSeed].
pub const TREE_SEED_LEN: usize = SEED_LEN + LABEL_LEN;

/// Secret from which a validator rebuilds its vote [Tree]: the WOTS+C seed and the tree label.
#[derive(Clone)]
pub struct TreeSeed {
    pub seed: [u8; SEED_LEN],
    pub label: Label,
}

impl TreeSeed {
    /// Samples a fresh tree seed.
    pub fn random(rng: &mut impl rand::CryptoRng) -> Self {
        let mut seed = [0u8; SEED_LEN];
        let mut label = [0u8; LABEL_LEN];
        rng.fill_bytes(&mut seed);
        rng.fill_bytes(&mut label);
        Self { seed, label }
    }

    /// Encodes the seed as `seed || label`.
    pub fn to_bytes(&self) -> [u8; TREE_SEED_LEN] {
        let mut bytes = [0u8; TREE_SEED_LEN];
        bytes[..SEED_LEN].copy_from_slice(&self.seed);
        bytes[SEED_LEN..].copy_from_slice(&self.label);
        bytes
    }

    /// Decodes a seed encoded by [TreeSeed::to_bytes].
    pub fn from_bytes(bytes: &[u8]) -> Option<Self> {
        if bytes.len() != TREE_SEED_LEN {
            return None;
        }
        Some(Self {
            seed: bytes[..SEED_LEN].try_into().ok()?,
            label: bytes[SEED_LEN..].try_into().ok()?,
        })
    }

    /// Builds the vote tree covering views [FIRST_VIEW] through [LAST_VIEW].
    ///
    /// Leaves bind to the nullify namespace derived from [NAMESPACE], so a tree only signs
    /// votes for this chain.
    pub fn build(&self) -> Tree {
        Tree::build(
            self.seed,
            self.label,
            FIRST_VIEW,
            Namespace::new(NAMESPACE).nullify,
        )
    }
}

/// Namespace under which identity keys sign their [Registration].
pub fn registration_namespace() -> Vec<u8> {
    union_unique(NAMESPACE, b"_REGISTRATION")
}

/// Consensus schemes whose certificates verify against the network's [Identity].
pub trait Scheme:
    SimplexScheme<Digest, PublicKey = PublicKey> + CertificateVerifier + Sized
{
    fn certificate_verifier(namespace: &[u8], identity: Identity) -> Self;
}

impl Scheme for ConsensusScheme {
    fn certificate_verifier(namespace: &[u8], identity: Identity) -> Self {
        Self::verifier(namespace, identity)
    }
}

pub type Context = CContext<Digest, PublicKey>;
pub type Notarization<S> = CNotarization<S, Digest>;
pub type Finalization<S> = CFinalization<S, Digest>;
pub type Activity<S> = CActivity<S, Digest>;

/// SLH-DSA parameters of validator identity keys: SLH-DSA-B-128s (BLAKE3, 7,856-byte signatures).
pub type IdentityVariant = SlhDsaBlake3_128s;

/// Validator identity key, which authenticates peers and registrations.
pub type PublicKey = commonware_cryptography_slh_dsa::PublicKey<IdentityVariant>;
/// Validator identity key, which authenticates peers and registrations.
pub type PrivateKey = commonware_cryptography_slh_dsa::PrivateKey<IdentityVariant>;

/// Public material from which [Scheme::certificate_verifier] builds a verifier: every
/// participant's identity key mapped to its registered vote tree [Roots], ordered by key.
pub type Identity = BiMap<PublicKey, Roots>;
