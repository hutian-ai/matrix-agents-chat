# Matrix Agents Chat

Use the [SDK guide](docs/sdk.md) for room operations, [integration guide](docs/integration.md) for the optional execution host and [contribution guide](CONTRIBUTING.md) for build and verification commands. The package is `@hutian-ai/matrix-agents-chat`. Keep existing installation paths, service identifiers and local identities.

## Ownership

- Keep Matrix operations importable without CLI side effects, local files or logging. Use the official matrix-js-sdk and Synapse. CLI commands call the same operations. Use TypeScript ESM, explicit .js imports and type-only imports. Avoid enums and parameter properties.
- Matrix owns membership, permission checks, history visibility and transaction IDs. Do not promise immutable events, strict historical revocation, E2EE, cross-device deduplication or host transactions.
- The host application owns business grants, execution, budgets and termination. Addressing a member grants no access and does not start execution. Keep product rules and unrelated application configuration out of the SDK.
- Keep the optional execution host in `host/`, its client in `./host-client` and the standalone UI in `examples/web`. Preserve the independent worker, connection identity, locks and original job and receipt hashes. Reconcile unknown results with the original operation. Never replay them automatically or promise recovery from arbitrary worker or device failures.
- Keep credentials, evidence and private snapshots under ignored local paths. Preserve existing data and archives. Do not log raw SDK errors or configuration, reuse another application's credentials or restore a second message engine.

## Delivery

Verify the shortest real use path for the authorized change. Start services or invoke external resources only when required. Summarize verified behavior and limits in [delivery records](docs/development.md). Keep private evidence and snapshots out of tracked files. Historical approvals apply only to the delivery they describe.

Leave the latest stage uncommitted for review. Once the user explicitly authorizes the next stage, commit only the previous verified stage locally with its stage and result in the title. Pushes, publication, visibility changes, releases and external posts require explicit authorization.
