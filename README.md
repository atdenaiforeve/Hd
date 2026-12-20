# Hd
Head quarters 


## Cloudflare relay

The first relay deployment is live as a Cloudflare Worker:

- Worker: `phantom-relay`
- Health endpoint: `https://phantom-relay.pagey101212.workers.dev/health`
- WebSocket endpoint: `wss://phantom-relay.pagey101212.workers.dev/ws`
- Durable Object: `PhantomRoom` (SQLite-backed)
- Operator secret binding: `OPERATOR_SECRET` (stored as a Cloudflare secret; never commit its value)

The Worker source is mirrored in `worker/worker.js`. The recipient connection is unauthenticated by design for this single-recipient prototype. The operator connection requires the secret via the WebSocket subprotocol. Keep the recipient informed that a live human operator is replying; do not present the conversation as autonomous AI.

The relay stores the latest 100 messages in the Durable Object. It is a prototype: before sharing publicly, add rate limiting, abuse reporting/block controls, and a clear privacy notice explaining that messages are stored.
