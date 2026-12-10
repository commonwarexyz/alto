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

/// Validators sorted by identity key, each with a consensus signer over a shared [Identity].
#[derive(Clone)]
pub struct Fixture {
    pub private_keys: Vec<PrivateKey>,
    pub participants: Vec<PublicKey>,
    pub schemes: Vec<ConsensusScheme>,
    pub identity: Identity,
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

/// Returns `n` deterministic validators.
///
/// Every validator builds a full vote tree, so fixtures are built once per `n` and shared by
/// all tests in the process.
pub fn fixture(n: u32) -> Fixture {
    seeded_fixture(0, n)
}

/// Returns `n` deterministic validators whose keys and trees depend on `seed`, so fixtures with
/// different seeds have disjoint identities.
pub fn seeded_fixture(seed: u16, n: u32) -> Fixture {
    static CACHE: OnceLock<Mutex<HashMap<(u16, u32), Fixture>>> = OnceLock::new();
    let mut cache = CACHE.get_or_init(Default::default).lock().unwrap();
    cache
        .entry((seed, n))
        .or_insert_with(|| build(seed, n))
        .clone()
}

fn build(seed: u16, n: u32) -> Fixture {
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

    // Build the vote trees in parallel.
    let trees: Vec<_> = thread::scope(|scope| {
        let handles: Vec<_> = validators
            .iter()
            .map(|(_, seed)| scope.spawn(|| seed.build()))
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
    let schemes = trees
        .into_iter()
        .map(|tree| {
            ConsensusScheme::signer(NAMESPACE, identity.clone(), tree)
                .expect("tree roots are registered")
        })
        .collect();
    let private_keys: Vec<_> = validators.into_iter().map(|(key, _)| key).collect();
    Fixture {
        participants: private_keys.iter().map(|key| key.public_key()).collect(),
        private_keys,
        schemes,
        identity,
    }
}
