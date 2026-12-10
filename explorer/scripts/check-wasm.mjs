import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";

// Checks the generated WASM against the deterministic WOTS+C fixture written by alto-types'
// explorer_wots_c_fixture_is_current test: 4 participants with registered vote tree roots and
// certificates from participants 0, 2, and 3.
const generatedDirectory = new URL("../src/alto_types/", import.meta.url);
const glue = await readFile(new URL("alto_types.js", generatedDirectory), "utf8");
const moduleUrl = `data:text/javascript;base64,${Buffer.from(glue).toString("base64")}`;
const altoTypes = await import(moduleUrl);
const binary = await readFile(new URL("alto_types_bg.wasm", generatedDirectory));
await altoTypes.default({ module_or_path: binary });

const fromHex = (hex) => Uint8Array.from(
  hex.match(/../g).map((byte) => Number.parseInt(byte, 16)),
);

const expectedArtifact = (fixture) => ({
  ...fixture,
  signature: Array.from(fromHex(fixture.signature)),
  block: {
    ...fixture.block,
    leader: Array.from(fromHex(fixture.block.leader)),
    parent: Array.from(fromHex(fixture.block.parent)),
    digest: Array.from(fromHex(fixture.block.digest)),
  },
});

const invalidateByte = (bytes, offset) => {
  const altered = bytes.slice();
  altered[offset] ^= 0x20;
  return altered;
};

assert.deepEqual(
  Array.from(altoTypes.blake3(new TextEncoder().encode("abc"))),
  Array.from(fromHex("6437b3ac38465133ffb63b75273a8db548c558465d79db03fd359c6cd5bd9d85")),
  "blake3",
);

const fixture = JSON.parse(await readFile(new URL("wots_c_fixture.json", import.meta.url), "utf8"));
const identity = fromHex(fixture.identity);
assert.equal(identity[0], 4, "fixture has 4 participants");

// The same participant keys with two participants' vote tree roots swapped.
const otherIdentity = fromHex(fixture.otherIdentity);

// A malformed identity verifies nothing.
const truncatedIdentity = identity.slice(0, identity.length - 1);

for (const [name, parse] of [
  ["notarization", altoTypes.parse_notarized],
  ["finalization", altoTypes.parse_finalized],
]) {
  const { bytes: encoded, blockOffset, ...expectedFields } = fixture[name];
  const bytes = fromHex(encoded);
  const value = expectedArtifact(expectedFields);
  assert.deepEqual(parse(identity, bytes), value, name);
  assert.equal(
    parse(identity, invalidateByte(bytes, fixture.signatureOffset + 100)),
    null,
    `rejects an incorrect ${name} vote`,
  );
  assert.equal(parse(otherIdentity, bytes), null, `rejects a ${name} for other registered roots`);
  assert.equal(parse(truncatedIdentity, bytes), null, `rejects a ${name} for a malformed identity`);
  // The cached verifier still serves the original identity after the others were tried.
  assert.deepEqual(parse(identity, bytes), value, `${name} after switching identities`);
  assert.deepEqual(altoTypes.parse_block(bytes.slice(blockOffset)), value.block, `${name} block`);
}
