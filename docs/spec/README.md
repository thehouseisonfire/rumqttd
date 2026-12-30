# MQTT server requirements

| Version | Specification digest | Requirement index | Source |
| --- | --- | --- | --- |
| 3.1.1 | [Markdown](mqtt-v3.1.1.md) | [JSON](mqtt-v3.1.1.requirements.json) | [OASIS](https://docs.oasis-open.org/mqtt/mqtt/v3.1.1/os/mqtt-v3.1.1-os.html) |
| 5.0 | [Markdown](mqtt-v5.0.md) | [JSON](mqtt-v5.0.requirements.json) | [OASIS](https://docs.oasis-open.org/mqtt/mqtt/v5.0/os/mqtt-v5.0-os.html) |

The digests and source fields come from the rumqtt project's generated MQTT
references. Each index retains the original extraction timestamp. Consult
the linked OASIS text when interpreting an obligation. Extracted summaries
can include adjacent clauses. The 3.1.1 index preserves the dotted OASIS
identifier `MQTT-3.1.2.7` for retained messages. The digest also contains an irregular
`MQTT-3-8.3-4` label outside the canonical index.

Each index tracks the server role. `unreviewed` means that applicability and
implementation still need review. `tested` records an exercised server
behavior. Read `scope` for feature-specific limitations. A passing case
covers the inputs it exercises. A full compliance audit requires reviewing
the entire obligation and its exceptions.

For each covered requirement, identify the handling function in `evidence`
and the test in `test_coverage` using `path::function`. Run
`python3 scripts/check-spec.py` to compare the indexed IDs with the digest
and verify those references. Run `cargo test --locked -p rumqttd-next --lib --test protocol --test sessions --test interop`
to exercise the evidence.
