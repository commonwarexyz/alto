use crate::{decode_identity, Block, ConsensusScheme, Finalized, Notarized, Scheme, NAMESPACE};
use commonware_codec::{Copying, Decode, Encode};
use commonware_consensus::Viewable;
use commonware_cryptography::{blake3::Digest, Blake3, Digestible, Hasher};
use commonware_parallel::Sequential;
use serde::Serialize;
use std::{cell::RefCell, rc::Rc};
use wasm_bindgen::prelude::*;

#[derive(Serialize)]
pub struct BlockJs {
    pub leader: Vec<u8>,
    pub parent: Vec<u8>,
    pub height: u64,
    pub timestamp: u64,
    pub digest: Vec<u8>,
}

impl From<&Block> for BlockJs {
    fn from(block: &Block) -> Self {
        Self {
            leader: block.context.leader.encode().to_vec(),
            parent: block.parent.to_vec(),
            height: block.height.get(),
            timestamp: block.timestamp,
            digest: block.digest().to_vec(),
        }
    }
}

/// A verified notarized or finalized block.
#[derive(Serialize)]
pub struct CertifiedBlockJs {
    pub view: u64,
    /// The BLAKE3 digest of the encoded certificate, which carries one WOTS+C vote per signer.
    pub signature: Vec<u8>,
    pub block: BlockJs,
}

/// Returns the BLAKE3 digest that identifies a verified certificate.
fn certificate_digest(
    certificate: &<ConsensusScheme as commonware_cryptography::certificate::Verifier>::Certificate,
) -> Vec<u8> {
    Blake3::hash(&[certificate.encode().as_ref()]).to_vec()
}

/// The verifier for one identity, keyed by the identity's BLAKE3 digest.
///
/// The verifier holds every participant's identity key and registered vote tree roots. The
/// encoded identity itself is not retained.
struct CachedVerifier {
    identity: Digest,
    verifier: Rc<ConsensusScheme>,
}

thread_local! {
    /// The verifier for the most recently used identity.
    ///
    /// The explorer verifies every artifact against the same identity, and building a verifier
    /// decodes and indexes every participant's roots.
    static VERIFIER: RefCell<Option<CachedVerifier>> = const { RefCell::new(None) };
}

/// Returns the verifier for `identity`, reusing the cached one when its digest matches.
///
/// Returns `None` if `identity` is not a valid encoded identity.
fn verifier(identity: &[u8]) -> Option<Rc<ConsensusScheme>> {
    let digest = Blake3::hash(&[identity]);
    VERIFIER.with_borrow_mut(|cached| {
        if let Some(entry) = cached {
            if entry.identity == digest {
                return Some(entry.verifier.clone());
            }
        }
        let decoded = decode_identity(Copying(identity)).ok()?;
        let verifier = Rc::new(ConsensusScheme::certificate_verifier(NAMESPACE, decoded));
        *cached = Some(CachedVerifier {
            identity: digest,
            verifier: verifier.clone(),
        });
        Some(verifier)
    })
}

/// Returns the verified notarized block, or null if it or `identity` is invalid.
///
/// `identity` is the encoded network identity: every participant's identity key and its
/// registered WOTS+C vote tree roots.
#[wasm_bindgen]
pub fn parse_notarized(identity: Vec<u8>, bytes: Vec<u8>) -> JsValue {
    let Some(verifier) = verifier(&identity) else {
        return JsValue::NULL;
    };
    let Ok(notarized) =
        Notarized::<ConsensusScheme>::decode_cfg(bytes, &Block::unbounded_codec_config())
    else {
        return JsValue::NULL;
    };
    if !notarized.verify(verifier.as_ref(), &Sequential) {
        return JsValue::NULL;
    }
    let notarized_js = CertifiedBlockJs {
        view: notarized.proof.view().get(),
        signature: certificate_digest(&notarized.proof.certificate),
        block: (&notarized.block).into(),
    };
    serde_wasm_bindgen::to_value(&notarized_js).unwrap_or(JsValue::NULL)
}

/// Returns the verified finalized block, or null if it or `identity` is invalid.
///
/// Arguments match [parse_notarized].
#[wasm_bindgen]
pub fn parse_finalized(identity: Vec<u8>, bytes: Vec<u8>) -> JsValue {
    let Some(verifier) = verifier(&identity) else {
        return JsValue::NULL;
    };
    let Ok(finalized) =
        Finalized::<ConsensusScheme>::decode_cfg(bytes, &Block::unbounded_codec_config())
    else {
        return JsValue::NULL;
    };
    if !finalized.verify(verifier.as_ref(), &Sequential) {
        return JsValue::NULL;
    }
    let finalized_js = CertifiedBlockJs {
        view: finalized.proof.view().get(),
        signature: certificate_digest(&finalized.proof.certificate),
        block: (&finalized.block).into(),
    };
    serde_wasm_bindgen::to_value(&finalized_js).unwrap_or(JsValue::NULL)
}

#[wasm_bindgen]
pub fn parse_block(bytes: Vec<u8>) -> JsValue {
    let Ok(block) = Block::decode_cfg(bytes, &Block::unbounded_codec_config()) else {
        return JsValue::NULL;
    };
    let block_js = BlockJs::from(&block);
    serde_wasm_bindgen::to_value(&block_js).unwrap_or(JsValue::NULL)
}

/// Returns the BLAKE3 digest of `bytes`, which the explorer uses to fingerprint an identity.
#[wasm_bindgen]
pub fn blake3(bytes: Vec<u8>) -> Vec<u8> {
    Blake3::hash(&[&bytes]).to_vec()
}
