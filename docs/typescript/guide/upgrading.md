# Upgrading

The TypeScript SDK starts at `0.1.0` and follows semantic versioning within the `0.x` series:
breaking changes get a minor bump while the API is still settling, and are called out here and in
the release notes.

The package is ESM-only. Use `import`, or `await import("rillkit")` from CommonJS tooling that
cannot load ESM directly.

## Release tags

TypeScript releases use their own tags: `node-v0.1.0` for a stable release and
`node-v0.1.0-rc.1` for a prerelease. Plain `vX.Y.Z` tags belong to the Python SDK and also
trigger its docs snapshots; never use one for TypeScript. A `node-v*` tag runs the npm release
workflow only after the package version matches the tag.

## Compatibility

- Node.js 22 or newer.
- Redis 6.2+ for the data plane; Redis 7+/Valkey 8 for tenant ACLs and sharded Pub/Sub.
- Protocol v1 with the Python SDK and `rillkit-server`.
- `redis` (node-redis) 6.x is the supported client version in this release. `Broker({ client })`
  can inject another compatible node-redis client.

## Before upgrading

1. Read the release notes and this page.
2. Run the shared conformance vectors: `npm run test:conformance`.
3. Run the integration matrix against your server versions.
4. Check the control-plane handshake and key descriptor if you run `relay` mode.

Report incompatibilities with the repository's issue template; a spec ambiguity is fixed in the
prose, the vectors and every SDK together.
