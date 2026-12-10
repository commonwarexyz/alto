//! Common types used throughout `alto`.

use commonware_codec::{Decode, Encode, Input};
use commonware_consensus::types::Epoch;
use commonware_utils::NZU64;
use std::num::NonZero;

mod block;
pub use block::{Block, Finalized, Notarized};

mod consensus;
pub use consensus::{
    registration_namespace, Activity, ConsensusEpoch, ConsensusScheme, ConsensusVariant, Context,
    Finalization, Identity, IdentityVariant, Notarization, PrivateKey, PublicKey, Registration,
    Roots, Scheme, Tree, TreeSeed, MAX_SLOTS, NUM_ROOTS, TREE_SEED_LEN,
};

#[cfg(any(test, feature = "mocks"))]
pub mod mocks;

/// Browser bindings for the explorer, which verifies certificates against the network's
/// [Identity].
pub mod wasm;

/// The unique namespace prefix used in all signing operations to prevent signature replay attacks.
pub const NAMESPACE: &[u8] = b"_ALTO";

/// The epoch number used in [commonware_consensus::simplex].
///
/// Because alto does not implement reconfiguration (validator set changes and resharing), we hardcode the epoch to 0.
///
/// For an example of how to implement reconfiguration and resharing, see [commonware-reshare](https://github.com/commonwarexyz/monorepo/tree/main/examples/reshare).
pub const EPOCH: Epoch = Epoch::zero();

/// The epoch length used in [commonware_consensus::simplex].
///
/// Because alto does not implement reconfiguration (validator set changes and resharing), we hardcode the epoch length to u64::MAX (to
/// stay in the first epoch forever).
///
/// For an example of how to implement reconfiguration and resharing, see [commonware-reshare](https://github.com/commonwarexyz/monorepo/tree/main/examples/reshare).
pub const EPOCH_LENGTH: NonZero<u64> = NZU64!(u64::MAX);

/// Largest participant set accepted by [decode_identity].
pub const MAX_PARTICIPANTS: usize = 10_000;

/// Decodes the network [Identity]: participant keys, which must be non-empty, sorted, unique,
/// and number at most [MAX_PARTICIPANTS], each followed in key order by its registered [Roots].
pub fn decode_identity(bytes: impl Input) -> Result<Identity, commonware_codec::Error> {
    Identity::decode_cfg(bytes, &((1..=MAX_PARTICIPANTS).into(), (), ()))
}

/// Builds the network [Identity] from each participant's key and [Registration].
///
/// Returns `None` if a registration is not signed by its participant's key for [EPOCH], or if
/// keys or roots repeat.
pub fn identity_from_registrations(
    registrations: impl IntoIterator<Item = (PublicKey, Registration)>,
) -> Option<Identity> {
    let namespace = registration_namespace();
    let participants = registrations
        .into_iter()
        .map(|(key, registration)| {
            (registration.epoch_id == EPOCH.get() && registration.verify(&key, &namespace))
                .then_some((key, registration.roots))
        })
        .collect::<Option<Vec<_>>>()?;
    Identity::try_from(participants).ok()
}

/// Returns the name of the host that runs the validator identified by `public_key`: the hex
/// encoding of the 32-byte SLH-DSA key.
///
/// Deployment instance names, configuration file names, and host lookups use this name.
pub fn host_name(public_key: &PublicKey) -> String {
    commonware_formatting::hex(&public_key.encode())
}

/// Kind of certified artifact in an indexer stream frame, encoded as the frame's first byte.
#[repr(u8)]
pub enum Kind {
    Notarization = 1,
    Finalization = 2,
}

impl Kind {
    pub fn from_u8(value: u8) -> Option<Self> {
        match value {
            1 => Some(Self::Notarization),
            2 => Some(Self::Finalization),
            _ => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mocks;
    use bytes::Bytes;
    use commonware_codec::{Copying, DecodeExt, EncodeSize, Read, Write};
    use commonware_consensus::{
        simplex::types::{Finalize, Notarize, Proposal},
        types::{Height, Round, View},
    };
    use commonware_cryptography::{blake3, Blake3, Digest, Digestible, Hasher, Signer};
    use commonware_parallel::Sequential;
    use commonware_utils::non_empty;

    #[test]
    fn block_data_above_one_mib_round_trips_and_is_committed_by_digest() {
        let context = Context {
            round: Round::new(EPOCH, View::new(9)),
            leader: mocks::private_key(0).public_key(),
            parent: (View::new(8), blake3::Digest::EMPTY),
        };
        let parent = Blake3::hash(&[b"parent"]);
        let empty = Block::new(context.clone(), parent, Height::new(10), 100, Bytes::new());
        let data = Bytes::from(vec![0xa5; 1024 * 1024 + 1]);
        let block = Block::new(context, parent, Height::new(10), 100, data.clone());

        assert_eq!(
            block.encode_size(),
            empty.encode_size() - Bytes::new().encode_size() + data.encode_size()
        );
        assert_eq!(block.encode_inline_size(), block.encode_size() - data.len());
        assert_ne!(block.digest(), empty.digest());
        assert_eq!(
            Block::decode_cfg(block.encode(), &Block::unbounded_codec_config()).unwrap(),
            block
        );
        assert_eq!(
            Block::decode_cfg(block.encode(), &Block::codec_config(1024 * 1024 + 1)).unwrap(),
            block
        );

        // Validators reject payloads larger than the configured block size before caching them.
        // Smaller payloads (e.g. the empty genesis block) still decode.
        assert!(Block::decode_cfg(block.encode(), &Block::codec_config(1024 * 1024)).is_err());
        assert_eq!(
            Block::decode_cfg(empty.encode(), &Block::codec_config(1024)).unwrap(),
            empty
        );
        assert_eq!(
            Block::decode_cfg(empty.encode(), &Block::codec_config(0)).unwrap(),
            empty
        );

        let mut encoded = block.encode().to_vec();
        let suffix = [1, 2, 3, 4];
        encoded.extend_from_slice(&suffix);
        let mut reader = Copying(encoded.as_slice());
        assert_eq!(
            Block::read_cfg(&mut reader, &Block::unbounded_codec_config()).unwrap(),
            block
        );
        assert_eq!(reader.0, suffix);
    }

    /// Returns an identity with the same keys as `identity` but the first two participants'
    /// roots swapped, so certificates from `identity` fail to verify against it.
    fn swapped_roots(identity: &Identity) -> Identity {
        let mut entries: Vec<_> = identity
            .iter()
            .map(|key| (key.clone(), identity.get_value(key).unwrap().clone()))
            .collect();
        let first = entries[0].1.clone();
        entries[0].1 = entries[1].1.clone();
        entries[1].1 = first;
        Identity::try_from(entries).unwrap()
    }

    fn certified_block(view: u64, leader: PublicKey) -> (Block, Proposal<blake3::Digest>) {
        let context = Context {
            round: Round::new(EPOCH, View::new(view)),
            leader,
            parent: (View::new(view - 1), Blake3::hash(&[b"parent"])),
        };
        let block = Block::new(
            context,
            Blake3::hash(&[b"parent"]),
            Height::new(10),
            1_786_513_323_130,
            Bytes::from_static(b"explorer fixture"),
        );
        let proposal = Proposal::new(
            Round::new(EPOCH, View::new(view)),
            View::new(view - 1),
            block.digest(),
        );
        (block, proposal)
    }

    #[test]
    fn wots_c_certified_blocks_round_trip_and_verify_against_identity() {
        let fixture = mocks::fixture(4);
        let verifier = fixture.verifier();
        let other_verifier =
            ConsensusScheme::certificate_verifier(NAMESPACE, swapped_roots(&fixture.identity));
        let schemes = &fixture.schemes;
        let (block, proposal) = certified_block(9, fixture.participants[0].clone());

        // Notarization
        let notarizes: Vec<_> = schemes
            .iter()
            .map(|scheme| Notarize::sign(scheme, proposal.clone()).unwrap())
            .collect();
        let notarization = Notarization::<ConsensusScheme>::from_notarizes(
            &schemes[0],
            non_empty![@&notarizes],
            &Sequential,
        )
        .unwrap();
        let notarized = Notarized::new(notarization, block.clone());
        let decoded = Notarized::<ConsensusScheme>::decode_cfg(
            notarized.encode(),
            &Block::unbounded_codec_config(),
        )
        .unwrap();
        assert_eq!(decoded, notarized);
        assert!(decoded.verify(&verifier, &Sequential));
        assert!(!decoded.verify(&other_verifier, &Sequential));

        // Finalization
        let finalizes: Vec<_> = schemes
            .iter()
            .map(|scheme| Finalize::sign(scheme, proposal.clone()).unwrap())
            .collect();
        let finalization = Finalization::<ConsensusScheme>::from_finalizes(
            &schemes[0],
            non_empty![@&finalizes],
            &Sequential,
        )
        .unwrap();
        let finalized = Finalized::new(finalization, block);
        let decoded = Finalized::<ConsensusScheme>::decode_cfg(
            finalized.encode(),
            &Block::unbounded_codec_config(),
        )
        .unwrap();
        assert_eq!(decoded, finalized);
        assert!(decoded.verify(&verifier, &Sequential));
        assert!(!decoded.verify(&other_verifier, &Sequential));
    }

    #[test]
    fn validators_cannot_sign_past_their_active_slots() {
        let seed = TreeSeed::random(&mut commonware_utils::test_rng());
        let tree = seed.build_prefix(1);
        let max_slots = tree.max_slots();
        let pk = mocks::private_key(99).public_key();
        let identity = Identity::try_from(vec![(pk.clone(), tree.roots())]).unwrap();
        let scheme = ConsensusScheme::signer(NAMESPACE, identity, tree).unwrap();

        for view in 1..=(max_slots as u64) {
            let (_, proposal) = certified_block(view, pk.clone());
            assert!(Notarize::sign(&scheme, proposal).is_some());
        }
        let (_, past) = certified_block(max_slots as u64 + 1, pk);
        assert!(Notarize::sign(&scheme, past).is_none());
    }



    #[test]
    fn tree_seeds_round_trip() {
        let seed = TreeSeed::random(&mut commonware_utils::test_rng());
        let decoded = TreeSeed::from_bytes(&seed.to_bytes()).unwrap();
        assert_eq!(decoded.seed, seed.seed);
        assert_eq!(decoded.label, seed.label);
        assert!(TreeSeed::from_bytes(&seed.to_bytes()[1..]).is_none());
    }

    #[test]
    fn identities_build_only_from_registrations_signed_for_this_epoch() {
        let fixture = mocks::fixture(4);
        let namespace = registration_namespace();
        let registrations: Vec<_> = fixture
            .private_keys
            .iter()
            .map(|key| {
                let roots = fixture
                    .identity
                    .get_value(&key.public_key())
                    .unwrap()
                    .clone();
                (
                    key.public_key(),
                    Registration::sign(key, &namespace, EPOCH.get(), roots),
                )
            })
            .collect();
        assert_eq!(
            identity_from_registrations(registrations.clone()).unwrap(),
            fixture.identity
        );

        // A registration presented under another participant's key is rejected.
        let mut misattributed = registrations.clone();
        misattributed[0].0 = registrations[1].0.clone();
        assert!(identity_from_registrations(misattributed).is_none());

        // A registration signed for another epoch is rejected.
        let mut stale = registrations.clone();
        let key = &fixture.private_keys[0];
        stale[0].1 = Registration::sign(key, &namespace, EPOCH.get() + 1, stale[0].1.roots.clone());
        assert!(identity_from_registrations(stale).is_none());

        // Registrations encode to their fixed size and decode back.
        let encoded = registrations[0].1.encode();
        assert_eq!(
            encoded.len(),
            <Registration as commonware_codec::FixedSize>::SIZE
        );
        assert_eq!(Registration::decode(encoded).unwrap(), registrations[0].1);
    }

    #[test]
    fn host_names_are_hex_keys() {
        let first = host_name(&mocks::private_key(0).public_key());
        let second = host_name(&mocks::private_key(1).public_key());
        assert_eq!(first.len(), 64);
        assert!(first.chars().all(|c| c.is_ascii_hexdigit()));
        assert_ne!(first, second);
    }

    #[test]
    fn identities_decode_only_bounded_sorted_participant_sets() {
        let identity = mocks::fixture(4).identity;
        assert_eq!(decode_identity(identity.encode()).unwrap(), identity);

        // Empty and trailing-byte encodings are rejected.
        assert!(decode_identity(Identity::default().encode()).is_err());
        let mut trailing = identity.encode().to_vec();
        trailing.push(0);
        assert!(decode_identity(trailing).is_err());

        // Unsorted keys are rejected.
        let keys: Vec<_> = identity.iter().cloned().collect();
        let mut unsorted = Vec::new();
        keys.len().write(&mut unsorted);
        for key in keys.iter().rev() {
            key.write(&mut unsorted);
        }
        for key in keys.iter() {
            identity.get_value(key).unwrap().write(&mut unsorted);
        }
        assert!(decode_identity(unsorted).is_err());

        // A length prefix above the bound is rejected before reading any key.
        assert!(decode_identity((MAX_PARTICIPANTS + 1).encode()).is_err());
    }

    /// The explorer's WASM check (`explorer/scripts/check-wasm.mjs`) verifies these
    /// artifacts. Run with `ALTO_UPDATE_FIXTURES=1` to rewrite the fixture after a deliberate
    /// format change.
    #[test]
    fn explorer_wots_c_fixture_is_current() {
        use commonware_formatting::hex;

        let fixture = mocks::fixture(4);
        let schemes = &fixture.schemes;
        let (block, proposal) = certified_block(9, fixture.participants[1].clone());

        // Certificates from a quorum that skips the second participant.
        let quorum = [&schemes[0], &schemes[2], &schemes[3]];
        let notarizes: Vec<_> = quorum
            .iter()
            .map(|scheme| Notarize::sign(*scheme, proposal.clone()).unwrap())
            .collect();
        let notarization = Notarization::<ConsensusScheme>::from_notarizes(
            &schemes[0],
            non_empty![@&notarizes],
            &Sequential,
        )
        .unwrap();
        let finalizes: Vec<_> = quorum
            .iter()
            .map(|scheme| Finalize::sign(*scheme, proposal.clone()).unwrap())
            .collect();
        let finalization = Finalization::<ConsensusScheme>::from_finalizes(
            &schemes[0],
            non_empty![@&finalizes],
            &Sequential,
        )
        .unwrap();

        // Offset of the first signer's vote payload: proposal, then signer bitmap.
        let signature_offset =
            proposal.encode_size() + notarization.certificate.signers.encode_size();
        let artifact = |name: &str, encoded: Vec<u8>, certificate: Vec<u8>, block_offset: usize| {
            format!(
                "  \"{name}\": {{\n    \"bytes\": \"{}\",\n    \"blockOffset\": {block_offset},\n    \"view\": 9,\n    \"signature\": \"{}\",\n    \"block\": {{\n      \"leader\": \"{}\",\n      \"parent\": \"{}\",\n      \"height\": 10,\n      \"timestamp\": {},\n      \"digest\": \"{}\"\n    }}\n  }}",
                hex(&encoded),
                hex(&Blake3::hash(&[&certificate])),
                hex(&block.context.leader.encode()),
                hex(&block.parent),
                block.timestamp,
                hex(&block.digest()),
            )
        };
        let json = format!(
            "{{\n  \"identity\": \"{}\",\n  \"otherIdentity\": \"{}\",\n  \"signatureOffset\": {signature_offset},\n{},\n{}\n}}\n",
            hex(&fixture.identity.encode()),
            hex(&swapped_roots(&fixture.identity).encode()),
            artifact(
                "notarization",
                Notarized::new(notarization.clone(), block.clone()).encode().to_vec(),
                notarization.certificate.encode().to_vec(),
                notarization.encode_size(),
            ),
            artifact(
                "finalization",
                Finalized::new(finalization.clone(), block.clone()).encode().to_vec(),
                finalization.certificate.encode().to_vec(),
                finalization.encode_size(),
            ),
        );

        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../explorer/scripts/wots_c_fixture.json");
        if std::env::var_os("ALTO_UPDATE_FIXTURES").is_some() {
            std::fs::write(&path, json).unwrap();
            return;
        }
        let current = std::fs::read_to_string(&path).unwrap_or_default();
        assert!(
            current == json,
            "{} is stale; rerun with ALTO_UPDATE_FIXTURES=1",
            path.display()
        );
    }
}
