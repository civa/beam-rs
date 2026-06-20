Beam is a lightweight solana transaction relay. send your txns to it over QUIC. use a staked keypair for staked connection

- slots + confirmations via Yellowstone gRPC, leader schedule via RPC.
- Prewarmed leader connection.
- Auth for whitelist access
- Needs a staked identity to land reliably.

```bash
cp beam.example.yaml beam.yaml   # fill in grpc/rpc/keypair
cargo run --bin beam
PRIVATE_KEY=/path/to/id.json BEAM_ADDR=host:11222 cargo run --bin sender
```
