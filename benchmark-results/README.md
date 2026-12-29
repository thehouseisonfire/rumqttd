# Local router baseline

Measured on 2026-12-28 on Linux x86_64, Intel Core i5-13500H, with rustc
1.100.1 and the workspace release profile. These short runs measure verified
QoS 0 deliveries per second through embedded links. They include payload
allocation and checking. Network transport and connection setup are excluded.

| Scenario | 772cbea | Initial rumqttd-next working tree |
| --- | ---: | ---: |
| [Round trip](../benchmarks/scenarios/roundtrip.toml) | 219,580 | 213,130 |
| [Four subscribers](../benchmarks/scenarios/fanout.toml) | 3,931,706 | 4,302,705 |

Each entry is the median of five runs after one warmup per build. The two
binaries ran in alternating order for successive pairs. The baseline used
the same [harness](../benchmarks/README.md) adapted to the original Cargo
package name and workspace metadata at `772cbea`. The fork includes dependency
changes. Scheduling noise and the short sample duration limit comparisons.
See the [individual samples](2026-12-28.jsonl) for the spread.

The [Linux memory run](../scripts/test-low-memory.sh) on the fork delivered
500,000 messages of 1 KiB to each of four subscribers under a 256 MiB address
space limit. Peak resident memory was 8,840 KiB for this workload.
