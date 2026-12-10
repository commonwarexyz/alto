# alto

[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](./LICENSE-MIT)
[![License: Apache 2.0](https://img.shields.io/badge/License-Apache%202.0-blue.svg)](./LICENSE-APACHE)
[![Codecov](https://codecov.io/gh/commonwarexyz/alto/graph/badge.svg?token=Y2A6Q5G25W)](https://codecov.io/gh/commonwarexyz/alto)
[![Ask DeepWiki](https://deepwiki.com/badge.svg)](https://deepwiki.com/commonwarexyz/alto)

## Components

_Components are designed for deployment in adversarial environments. If you find an exploit, please refer to our [security policy](./SECURITY.md) before disclosing it publicly (an exploit may equip a malicious party to attack users of a primitive)._

* [chain](./chain/README.md): A minimal (and wicked fast) blockchain built with the [Commonware Library](https://github.com/commonwarexyz/monorepo).
* [client](./client/README.md): Interact with an `alto` indexer.
* [deploy](./deploy/README.md): Deploy an instance of `alto`.
* [explorer](./explorer/README.md): Visualize `alto` activity.
* [follower](./follower/README.md): Run a follower node for `alto`.
* [indexer](./indexer/README.md): Serve `alto` activity.
* [inspector](./inspector/README.md): Inspect `alto` activity.
* [types](./types/README.md): Common types used throughout `alto`.
* [validator](./validator/README.md): Run a validator node for `alto`.

## Post-Quantum Proof of Concept

This branch is a proof of concept that runs `alto` on hash-based post-quantum cryptography, with
BLAKE3 as the only primitive:

```text
  piece                  scheme                                   size
  ---------------------  ---------------------------------------  -----------------------------
  block digests          BLAKE3                                   32 B
  validator identity     SLH-DSA-B-128s (BLAKE3)                  32 B key, 7,856 B signature
  vote tree registration identity signature over 64 Merkle roots  8,912 B per validator
  consensus votes        WOTS+C (BLAKE3, w = 256) + Merkle path   448 B notarize, 480 B finalize
  peer transport         SLH-DSA handshake, WOTS+C (w = 16)       544 B per record, no encryption
                         chained signature on every record
```

* Each validator commits to a vote tree of one-time WOTS+C keys covering views 0 through 65,535
  and registers its 64 roots with its identity key. Consensus certificates carry one vote per
  signer. A finalization keeps `f + 1` full votes and compacts the rest to 224-byte reveals.
* Vote trees are fixed at genesis. A network stops making progress after view 65,535, so size
  runs with `--leader-delay-ms` accordingly (65,536 views last about 5.5 minutes at 5 ms and
  1.8 hours at 100 ms).
* Peers authenticate with their SLH-DSA identity keys and sign every record with a chained WOTS+C
  key. There is no key exchange and no encryption: payloads travel in cleartext.
* Leaders are either rotating (a new round-robin leader every view; there is no threshold VRF) or
  stable (one round-robin leader per term, with pipelined optimistic views).
* The network identity is every validator's identity key and registered roots (about 1 KB per
  validator). The indexer, follower, inspector, and explorer verify every vote against it.

SLH-DSA-B and WOTS+C over BLAKE3 are not standardized parameter sets. This branch is for
experiments only.

See [deploy](./deploy/README.md) for local and remote deployments.

## Licensing

This repository is dual-licensed under both the [Apache 2.0](./LICENSE-APACHE) and [MIT](./LICENSE-MIT) licenses. You may choose either license when employing this code.

## Support

If you have any questions about `alto`, we encourage you to post in [GitHub Discussions](https://github.com/commonwarexyz/monorepo/discussions). We're happy to help!
