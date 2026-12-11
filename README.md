# Online scientific event repartitioning

A router serves immutable diagnostics by integer key. The initial layout uses `key % 2` across two SQLite WAL nodes. The four-bucket layout uses `key % 4` and places buckets 0–1 on the first node and 2–3 on the second. `/begin` enters a durable dual-write phase. `/migrate` reads a bounded snapshot of acknowledged events, copies it and verifies the destination before switching reads. New submissions can finish during copying. An incomplete node write can retry with the same key and text. Readers see only acknowledged events. Old bucket data is retained.

Python 3.11 with SQLite. This baseline uses one router on a trusted local network. It supports 65,536 possible IDs and stores the authoritative receipts in the router's WAL database. Copy snapshots the bounded receipt set in memory. Compose uses temporary databases and a cached verifier image or compatible cached image selected with `PARTITION_IMAGE`.

The synthetic four-container demo checks both copies during migration, submits concurrent writes, and reads all 38 acknowledged events from their expected new buckets.

```sh
python3 -B -m unittest -v
python3 -B demo.py
sh check.sh
```
