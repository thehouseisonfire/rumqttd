# Broker baselines

## Loopback TCP on 2026-12-29

Each cell is the median of six [individual samples](2026-12-29-tcp.jsonl).
The [workload definitions and commands](../benchmarks/README.md#tcp-workloads)
describe how to repeat the comparison. The test host ran Linux 7.4.0 on an
Intel Core i5-13500H. Both Rust brokers used rustc 1.100.1 and their release
profiles. Upstream is `bytebeamio/rumqtt` at `e886a78`. The fork is the working
tree based on `460a9d1` with the QoS and CONNACK changes in this patch.
Mosquitto was the CachyOS package at version 2.1.4.

### Rates

Connections count successful CONNECT through CONNACK exchanges per second.
The other columns count **verified deliveries per second**. Fan-out delivers
four messages for each publication. The last column counts only deliveries
to the fast reader while a second subscriber stops reading.

| MQTT | Broker | Connections/s | Round trip | Fan-in | Fan-out | Fast reader |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| 3.1.1 | rumqttd-next | 919 | 77,490 | 843,983 | 2,689,931 | 936,328 |
| 3.1.1 | Upstream | 922 | 79,252 | 853,002 | 2,644,879 | 884,752 |
| 3.1.1 | Mosquitto | 57,046 | 149,711 | 811,223 | 598,144 | 644,741 |
| 5 | rumqttd-next | 923 | 69,014 | 793,609 | 2,645,156 | 871,361 |
| 5 | Upstream | 915 | 72,222 | 843,196 | 2,631,475 | 865,944 |
| 5 | Mosquitto | 71,683 | 148,686 | 811,178 | 639,657 | 657,081 |

Every fast subscriber received every expected publication. When the stalled
subscriber resumed, all three brokers delivered the recovery marker. In the
fork's runs the stalled reader missed 16,637 to 21,512 of 32,768 QoS 0
publications. The test sends 8 MiB against 1 MiB of configured log retention.
Socket buffers and different queue policies influence that count.

### Round-trip latency and broker memory

Latency columns are medians of per-run percentiles in microseconds. RSS
estimates use the first group of 128 clients. The last column gives the
median RSS increase over the probe-only baseline 250 ms after the fifth
group disconnected.

| MQTT | Broker | P50 µs | P95 µs | P99 µs | Idle KiB/client | Active KiB/client | After churn MiB |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 3.1.1 | rumqttd-next | 11.8 | 15.0 | 17.7 | 35.8 | 37.8 | 8.6 |
| 3.1.1 | Upstream | 12.2 | 14.3 | 16.3 | 43.3 | 46.1 | 14.1 |
| 3.1.1 | Mosquitto | 6.6 | 6.9 | 9.5 | 5.0 | 5.1 | 0.6 |
| 5 | rumqttd-next | 12.2 | 18.9 | 21.0 | 35.8 | 37.7 | 8.6 |
| 5 | Upstream | 13.2 | 15.0 | 17.8 | 43.3 | 46.1 | 14.2 |
| 5 | Mosquitto | 6.6 | 6.9 | 9.4 | 5.0 | 5.1 | 0.6 |

In a separate [50-round churn run](2026-12-29-churn.jsonl), each listener
handled 6,400 connections. MQTT 3.1.1 RSS rose from 6,992 KiB to 18,176 KiB.
MQTT 5 rose from 6,684 KiB to 20,344 KiB and still grew in the last ten
rounds. RSS alone cannot distinguish allocator reuse from live allocations.

The [connection admission study](connection-admission/README.md) investigates why both Rust
brokers were near 920 connections/s with zero configured accept delay.
The short traffic samples and shared host make smaller throughput
differences difficult to interpret. These results apply to this loopback
QoS 0 workload only.

## Local router baseline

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
