//! Deterministic validator fixtures for tests.

use crate::{ConsensusScheme, Identity, PrivateKey, PublicKey, TreeSeed, NAMESPACE};
use commonware_cryptography::Signer as _;
use commonware_math::algebra::Random as _;
use rand::{rngs::StdRng, SeedableRng as _};
use std::{
    collections::HashMap,
    sync::{Mutex, OnceLock},
    thread,
};

/// Active subtrees precomputed per fixture validator (`8 * 512 = 4,096` slots), covering
/// 1,000+ block simulations while exercising the full `Epoch2p23Roots16384` wire geometry.
const FIXTURE_ACTIVE_ROOTS: usize = 8;

/// Immutable validator identities and seeds cached per `(seed, n)`.
struct CachedSetup {
    private_keys: Vec<PrivateKey>,
    participants: Vec<PublicKey>,
    tree_seeds: Vec<TreeSeed>,
    identity: Identity,
}

impl CachedSetup {
    fn instantiate(&self) -> Fixture {
        let schemes: Vec<_> = thread::scope(|scope| {
            let handles: Vec<_> = self
                .participants
                .iter()
                .zip(&self.tree_seeds)
                .map(|(pk, seed)| {
                    let identity = &self.identity;
                    scope.spawn(move || {
                        let own_roots = identity
                            .get_value(pk)
                            .expect("participant registered")
                            .clone();
                        let tree = seed
                            .from_roots(own_roots)
                            .expect("fixture seed matches registered roots");
                        ConsensusScheme::signer(NAMESPACE, identity.clone(), tree)
                            .expect("tree roots are registered")
                    })
                })
                .collect();
            handles.into_iter().map(|h| h.join().unwrap()).collect()
        });
        Fixture {
            private_keys: self.private_keys.clone(),
            participants: self.participants.clone(),
            schemes,
            identity: self.identity.clone(),
            tree_seeds: self.tree_seeds.clone(),
        }
    }
}

/// Validators sorted by identity key, each with a fresh consensus signer over a shared [Identity].
///
/// Cloning a `Fixture` produces independent signers reconstructed from their registered roots
/// (`next_slot = 0`), matching a fresh process start / crash-recovery restart.
pub struct Fixture {
    pub private_keys: Vec<PrivateKey>,
    pub participants: Vec<PublicKey>,
    pub schemes: Vec<ConsensusScheme>,
    pub identity: Identity,
    tree_seeds: Vec<TreeSeed>,
}

impl Clone for Fixture {
    fn clone(&self) -> Self {
        let setup = CachedSetup {
            private_keys: self.private_keys.clone(),
            participants: self.participants.clone(),
            tree_seeds: self.tree_seeds.clone(),
            identity: self.identity.clone(),
        };
        setup.instantiate()
    }
}

impl Fixture {
    /// Returns a verifier for the fixture's [Identity].
    pub fn verifier(&self) -> ConsensusScheme {
        ConsensusScheme::verifier(NAMESPACE, self.identity.clone())
    }
}

/// Returns the deterministic identity key derived from `seed`.
pub fn private_key(seed: u64) -> PrivateKey {
    PrivateKey::random(StdRng::seed_from_u64(seed))
}

/// Returns `n` deterministic validators with fresh independent signing state.
pub fn fixture(n: u32) -> Fixture {
    seeded_fixture(0, n)
}

/// Returns `n` deterministic validators whose keys and trees depend on `seed`, so fixtures with
/// different seeds have disjoint identities. Each call returns fresh independent signers.
pub fn seeded_fixture(seed: u16, n: u32) -> Fixture {
    static CACHE: OnceLock<Mutex<HashMap<(u16, u32), CachedSetup>>> = OnceLock::new();
    let mut cache = CACHE.get_or_init(Default::default).lock().unwrap();
    let setup = cache.entry((seed, n)).or_insert_with(|| build(seed, n));
    setup.instantiate()
}

fn build(seed: u16, n: u32) -> CachedSetup {
    // Derive keys and tree seeds from a seed space disjoint across fixtures.
    let base = (u64::from(seed) << 48) | (u64::from(n) << 32);
    let mut validators: Vec<_> = (0..u64::from(n))
        .map(|i| {
            let key = private_key(base + i);
            let seed = TreeSeed::random(&mut StdRng::seed_from_u64(!(base + i)));
            (key, seed)
        })
        .collect();
    validators.sort_by_key(|(key, _)| key.public_key());

    // Build the vote tree prefixes in parallel.
    let trees: Vec<_> = thread::scope(|scope| {
        let handles: Vec<_> = validators
            .iter()
            .map(|(_, seed)| scope.spawn(|| seed.build_prefix(FIXTURE_ACTIVE_ROOTS)))
            .collect();
        handles.into_iter().map(|h| h.join().unwrap()).collect()
    });
    let identity = Identity::try_from(
        validators
            .iter()
            .zip(&trees)
            .map(|((key, _), tree)| (key.public_key(), tree.roots()))
            .collect::<Vec<_>>(),
    )
    .expect("fixture keys and roots are unique");
    let (private_keys, tree_seeds): (Vec<_>, Vec<_>) = validators.into_iter().unzip();
    let participants: Vec<_> = private_keys.iter().map(|key| key.public_key()).collect();
    CachedSetup {
        private_keys,
        participants,
        tree_seeds,
        identity,
    }
}
