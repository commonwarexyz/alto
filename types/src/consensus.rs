use commonware_consensus::simplex::{
    scheme::{wots_c, Scheme as SimplexScheme},
    types::{
        Activity as CActivity, Context as CContext, Finalization as CFinalization,
        Notarization as CNotarization,
    },
};
use commonware_cryptography::{blake3::Digest, certificate::Verifier as CertificateVerifier};
use commonware_cryptography_slh_dsa::SlhDsaBlake3_128f;
use commonware_cryptography_wots_c::{
    consensus::{Epoch2p23Roots16384, EpochConfig, EpochRegistration, EpochRoots, EpochTree},
    Label, WotsCBlake3W512, LABEL_LEN, SEED_LEN,
};
use commonware_parallel::{Sequential, Strategy};
use commonware_utils::{ordered::BiMap, union_unique};

use crate::NAMESPACE;

/// WOTS+C parameters of consensus votes: BLAKE3 top-of-the-hypercube `w = 512, l = 14`
/// (240-byte signatures).
pub type ConsensusVariant = WotsCBlake3W512;

/// Geometry of each validator's vote tree: `2^23` (8,388,608) sequential slots across 16,384
/// Merkle roots (256 KiB/validator, subtree height 9 -> 388-byte votes, 6.93 days at 7 blk/s).
pub type ConsensusEpoch = Epoch2p23Roots16384;

/// Consensus WOTS+C votes and certificates.
///
/// Each validator signs votes with sequential one-time WOTS+C slots committed by its registered
/// [Roots]. Its SLH-DSA-B-128f identity key signs only peer handshakes and epoch [Registration]s.
pub type ConsensusScheme = wots_c::Scheme<PublicKey, ConsensusVariant, ConsensusEpoch>;

/// A validator's published vote tree roots for [crate::EPOCH].
pub type Roots = EpochRoots<ConsensusVariant, ConsensusEpoch>;

/// A validator's [Roots], signed by its identity key under [registration_namespace].
pub type Registration = EpochRegistration<PublicKey, ConsensusVariant, ConsensusEpoch>;

/// A validator's secret sliding vote tree.
pub type Tree = EpochTree<ConsensusVariant, ConsensusEpoch>;

/// Maximum number of consensus votes a validator can sign in one epoch tree.
pub const MAX_SLOTS: u64 = ConsensusEpoch::SLOTS as u64;

/// Number of published Merkle subtree roots per validator.
pub const NUM_ROOTS: usize = ConsensusEpoch::NUM_ROOTS;

/// Length of an encoded [TreeSeed].
pub const TREE_SEED_LEN: usize = SEED_LEN + LABEL_LEN;

/// Secret from which a validator builds or reconstructs its sliding vote [Tree].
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

    /// Builds the full vote tree covering all [MAX_SLOTS] signing slots.
    pub fn build(&self) -> Tree {
        Tree::build(self.seed, self.label)
    }

    /// Builds a prefix of `active_roots` genuine subtrees (in `1..=NUM_ROOTS`) using the full
    /// `ConsensusEpoch` wire geometry.
    pub fn build_prefix(&self, active_roots: usize) -> Tree {
        Tree::build_prefix(self.seed, self.label, active_roots, &Sequential)
    }

    /// Parallel variant of [TreeSeed::build_prefix].
    pub fn build_prefix_parallel(&self, active_roots: usize, strategy: &impl Strategy) -> Tree {
        Tree::build_prefix(self.seed, self.label, active_roots, strategy)
    }

    /// Reconstructs the sliding [Tree] directly from published [Roots] without rebuilding all
    /// `NUM_ROOTS` subtrees (verifies subtree 0 against `roots`).
    pub fn from_roots(&self, roots: Roots) -> Option<Tree> {
        if roots.label != self.label {
            return None;
        }
        Tree::from_roots(self.seed, roots)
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

/// SLH-DSA parameters of validator identity keys: SLH-DSA-B-128f (BLAKE3 fast, 17,088-byte sigs).
pub type IdentityVariant = SlhDsaBlake3_128f;

/// Validator identity key, which authenticates peers and registrations.
pub type PublicKey = commonware_cryptography_slh_dsa::PublicKey<IdentityVariant>;
/// Validator identity key, which authenticates peers and registrations.
pub type PrivateKey = commonware_cryptography_slh_dsa::PrivateKey<IdentityVariant>;

/// Public material from which [Scheme::certificate_verifier] builds a verifier: every
/// participant's identity key mapped to its registered vote tree [Roots], ordered by key.
pub type Identity = BiMap<PublicKey, Roots>;
