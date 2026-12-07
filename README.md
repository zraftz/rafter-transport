# Rafter Transport

Peer-message encoding and authenticated transport for [Rafter](https://github.com/zraftz/rafter).

- `rafter-codec` encodes and decodes Raft messages and calculates receive limits for transports.
- `rafter-transport-tls` connects peers over mutual TLS and implements the [Rafter service](https://github.com/zraftz/rafter-app) transport contract. It provides bounded queues, persistent connections, and per-group peer authorization.

Embeddings supply resolved endpoints, TLS identities, and authorization policy. Use exact Git revisions while the stack is in development.

Run `zcheck` for formatting, architecture checks, lints, and tests.

[Apache-2.0 license](LICENSE)
