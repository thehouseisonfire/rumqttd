# Changelog

See the [broker changelog](rumqttd/CHANGELOG.md) for recent releases.

## Earlier upstream releases

### R19
---
rumqttd v0.12.1
-------
- Remove build.rs as it is not required now (#544)
- Stress test router to against 10k connections (#511)
- Make router::Meter public (#521)
- Expose prometheus scraping endpoints for router metricss (#522)
- Make configuration file optional for running the broker and add subcommand to generate default configuration file (#523)
- Use CA path in correct argument position (#529)
- Support retransmission after reconnect (#534)

misc
---
- Remove rumqttd-old in favour of rumqttd (#530)
- Optimize Github CI workflow (#526)
- Revamp Readme and rename demo.toml to rumqttd.toml (#532)
---

### R18
---
rumqttd v0.12.0-beta.2
-------
- Add meters related to router, subscriptions, and connections (#508)
- Allow multi-tenancy validation for mtls clients with `Org` set in certificates (#505)
- Add `tracing` for structured, context-aware logging (#499, #503)
- Add the ablity to change log levels and filters dynamically at runtime (#499)
- Added properties field to `Unsubscribe`, `UnsubAck`, and `Disconnect` packets so its consistent with other packets. (#480)
- Changed default segment size in demo config to 100MB (#484)
- Allow subscription on topic's starting with `test` (#494)
-----------

### R17
---
rumqttd v0.12.0-beta.1
-------
- MQTT5 support, StructOpt/Clap based CLI, change in config format (next generation broker) (#442)
- Make dependency on `rustls-pemfile` optional (#439)
- Build rumqttd docker image with alpine (#461)
-----------

### R12
----------------
rumqttd v0.11.0
-----------
- Enable compilation without rustls as a dependency using `--no-default-features` (#365)
- Better error messages (#385)
-----------

### R11
----------------
rumqttd v0.10.0
-----------
- `tokio_rustls` upgraded to 0.23.2

The broker dropped its dependency on `mqttbytes` after it moved into a separate repository.

### R10
----------------

mqttbytes v0.6.0
-----------
* More public fields in v5

rumqttd v0.9.0
-----------
- Use updated mqttbytes

### R9
----------------

mqttbytes v0.5.0
-----------
* Make username and password public in connect packet
* Make protocol field in v5 public

rumqttd v0.8.0
-----------
- Add server side password check

### R8
----------------

mqttbytes v0.4.0
-----------
* Make publish `len` public

rumqttd v0.7.0
-----------
- **changed** Update to mqttbytes 0.4
- **changed** Native tls support

### R7
----------------

mqttbytes v0.3.0
-----------
- **fix** Connack and suback packet mixup during mqtt 5 implementation [**breaking**] 

rumqttd v0.4.0
-----------
- **changed** Update to mqttbytes 0.2 [**breaking**]
-**changed** Make profiler a feature, not target.cfg (#243)
- **changed** Handling error cases if the key is parsed but is not valid. (#241)
-**changed** Replace hard coded 0.0.0.0 bind with configuration option (#262)

misc
----------
- update CI

### R6
----------------
mqttbytes v0.2.1
-----------
- **changed** Update README

rumqttd v0.5.0
-----------
- **changed** Improve error reporting
- **changed** Update to warp 0.3 and remove tokio compat
- **changed** Disable async link for this release due to compilaiton error [**breaking**]
- **fix** Fix windows compilation due to pprof
- **fix** Fix collision retransmission logic

benchmarks
-----------
- **feature** Adds NATS to compare parser throughput benchmarks

### R5
----------------
mqttbytes v0.2.0
-----------
- **feature** Complete mqtt 5 implementation
- **fix** Split mqtt 4 and 5 into modules [**breaking**] 

rumqttd v0.4.0
-----------
- **changed** Update to mqttbytes 0.2 [**breaking**]

misc
----------
- Add mqtt 4 and 5 parsers to benchmarking suite for comparsion

### R4
----------------
mqttbytes v0.1.0
-----------
- **changed** Deprecate mqtt4/5bytes to combine them in mqttbytes

rumqttd v0.3.0
-----------
- **changed** Update to tokio 1.0 and `bytes` 1.0 [**breaking**]

misc
----------
- Improve benchmarking suite with plots

Thanks to all the contributors who made this release possible

Andrew Walbran
Jonas Platte
Daniel Egger
Mihail Malo
Alex Mikhalev

### R3
----------------
mqtt4bytes v0.4.0
-----------
- **changed** Update to `bytes` 0.6 [**breaking**]

rumqttd v0.2.0
-----------
- **feature** Metrics server
- **feature** Improve configuration schema
- **feature** Support multiple servers on different ports
- **changed** Update to tokio 0.3 and `bytes` 0.6 [**breaking**]
- **fixed** Fix collisions due to publish batches

misc
----------
- Add license file
- Improve benchmarking suite with plots

### R2
----------------
mqtt4bytes v0.3.0
-----------
- **changed** LastWill API now looks similar to publish API [**breaking**]

rumqttd v0.1.0
-----------
- **fixed** 0 keepalive handling
- **fixed** Disconnect and qos 2 handling
- **feature** Offline storage, retained messages, will, unsubscribe
- **misc** Paho interoperability test suite conformance
- **internal** Performance improvements

### R1
----------------

rumqttlog v0.2.0
-----------
- Redesign by embedding tracker inside router's connection
- Redesign with a hybrid of push and pull model

rumqttd v0.0.6
-----------
- Manually setup 1 router thread and 1 io thread
- Add names to threads
- Compatibility with rumqttlog
