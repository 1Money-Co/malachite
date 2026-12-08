# WAL captured after v0.7 proposal activation

The fixture was captured from the Malachite test application built at
`924ddf6503527c8831abe3bd78de361a027bd396`, the exact 1Money v0.7 preparation pin used by Emerald.
The application uses a test validator and its own protobuf codec.

The capture used the v0.7 `n3f0_consensus_mode` integration harness with one validator of voting power 100,
`PartsOnly` at startup, `proposal_and_parts_height = 3`, and a two-second finalization target. It observed a
signed proposal published at height 3, then stopped on `Decided` at height 4 before the next height started.
The validator used the harness's random number generator seeded with `0x42`. The four recorded inputs at height 4
are the proposed value, signed proposal, prevote and precommit. The files were copied after the WAL worker stopped.

| File | SHA-256 |
| --- | --- |
| `consensus.wal` | `69c170ec725125a7ca4500f5132589f759864c1be80c602a5004d8692b65e103` |
| `consensus.wal.managed` | `0acb4044c6fc2079bcb2319e539e3a01d42e90b189bc675516d96ceb5cd662b8` |
| `consensus.wal.checkpoint` | `56279ae4bfddf267b924da9d7aa56fc091d81efc46ca26baf33a3aaa3379f853` |
