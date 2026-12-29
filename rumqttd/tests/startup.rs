use rumqttd::{Broker, BrokerError, Config, Router, SegmentConfig, TlsConfig};
use std::{collections::HashMap, io, net::TcpListener, time::Duration};
use tokio::{process::Command, time::timeout};

const SETTINGS: &str = r#"
id = 0
[router]
max_connections = 16
max_outgoing_packet_count = 16
max_segment_size = 1024
max_segment_count = 2

[v4.first]
name = "first"
listen = "127.0.0.1:0"
next_connection_delay_ms = 0
[v4.first.connections]
connection_timeout_ms = 1000
max_payload_size = 1024
max_inflight_count = 16
"#;

#[path = "support/blocking.rs"]
mod blocking;
use blocking::{bounded, retry_port_contention};

fn config(extra: &str) -> Config {
    config::Config::builder()
        .add_source(config::File::from_str(
            &format!("{SETTINGS}{extra}"),
            config::FileFormat::Toml,
        ))
        .build()
        .unwrap()
        .try_deserialize()
        .unwrap()
}

#[test]
fn invalid_router_limits_fail_before_any_filters_are_created() {
    let mut settings = config("");
    settings.router.custom_segment = Some(HashMap::from([(
        "unused/#".into(),
        SegmentConfig {
            max_segment_size: 1024,
            max_segment_count: 0,
        },
    )]));
    let error = Broker::try_new(settings).err().unwrap();
    assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
    assert!(error.to_string().contains("unused/#"));

    let mut limits = config("").router;
    limits.max_segment_size = 1023;
    assert!(Router::try_new(0, limits).is_err());
}

#[test]
fn local_links_work_without_network_listeners() {
    bounded(|| {
        let mut settings = config("");
        settings.v4.as_mut().unwrap().clear();
        let mut broker = Broker::try_new(settings).unwrap();
        broker.link("local").unwrap();
        assert!(matches!(broker.start(), Err(BrokerError::Config(_))));
    });
}

#[test]
fn zero_intervals_are_rejected_before_starting_threads() {
    bounded(|| {
        for extra in [
            "[metrics.alerts]\npush_interval = 0",
            "[prometheus]\ninterval = 0",
        ] {
            let mut broker = Broker::try_new(config(extra)).unwrap();
            assert!(matches!(broker.start(), Err(BrokerError::Config(_))));
        }
    });
}

#[test]
fn failed_prometheus_start_preserves_local_capacity_and_releases_listeners() {
    bounded(|| retry_port_contention(check_prometheus_failure));
}

fn check_prometheus_failure() -> io::Result<()> {
    let busy = TcpListener::bind("127.0.0.1:0")?;
    let busy_addr = busy.local_addr()?;
    let mqtt = TcpListener::bind("127.0.0.1:0")?;
    let console = TcpListener::bind("127.0.0.1:0")?;
    let mqtt_addr = mqtt.local_addr()?;
    let console_addr = console.local_addr()?;
    let mut settings = config(&format!(
        r#"
[console]
listen = "{console_addr}"
[prometheus]
listen = "{busy_addr}"
interval = 1
"#,
    ));
    settings.router.max_connections = 1;
    settings
        .v4
        .as_mut()
        .unwrap()
        .get_mut("first")
        .unwrap()
        .listen = mqtt_addr;
    let mut broker = Broker::try_new(settings)?;
    drop((mqtt, console));
    for _ in 0..2 {
        let BrokerError::Io(error) = broker.start().unwrap_err() else {
            panic!("expected Prometheus bind failure at {busy_addr}");
        };
        if error.kind() == io::ErrorKind::AddrInUse {
            return Err(error);
        }
        assert!(
            error.to_string().starts_with(&format!(
                "cannot start Prometheus at {busy_addr}: failed to create HTTP listener"
            )),
            "{error}"
        );
        let _mqtt = TcpListener::bind(mqtt_addr)?;
        let _console = TcpListener::bind(console_addr)?;
    }
    broker.link("local").unwrap();
    Ok(())
}

#[cfg(all(feature = "use-rustls", not(feature = "verify-client-cert")))]
#[test]
fn configured_ca_requires_client_verification() {
    bounded(|| {
        let mut settings = config("");
        settings.v4.as_mut().unwrap().get_mut("first").unwrap().tls = Some(TlsConfig::Rustls {
            capath: Some("ca.pem".into()),
            certpath: "server.pem".into(),
            keypath: "key.pem".into(),
        });
        let err = Broker::try_new(settings).unwrap().start().unwrap_err();
        assert!(err.to_string().contains("verify-client-cert"), "{err}");
    });
}

#[tokio::test]
async fn invalid_tls_settings_fail_before_accepting_connections() {
    let mut settings = config("");
    let mut server = settings.v4.take().unwrap().remove("first").unwrap();
    server.tls = Some(TlsConfig::Rustls {
        capath: None,
        certpath: String::new(),
        keypath: String::new(),
    });
    let router = Router::try_new(0, settings.router).unwrap().spawn();
    let listener = tokio::net::TcpListener::bind(server.listen).await.unwrap();
    let mut server = rumqttd::Server::new(server, router, rumqttd::protocol::v4::V4);
    let result = timeout(
        Duration::from_secs(2),
        server.serve(listener, rumqttd::LinkType::Remote),
    )
    .await
    .unwrap();
    assert!(result.is_err());
}

#[tokio::test]
async fn cli_reports_a_busy_second_listener_and_exits_unsuccessfully() {
    let busy = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = busy.local_addr().unwrap();
    let path = std::env::temp_dir().join(format!("rumqttd-{}.toml", uuid::Uuid::new_v4()));
    std::fs::write(
        &path,
        format!(
            r#"{SETTINGS}
[v5.second]
name = "second"
listen = "{addr}"
next_connection_delay_ms = 0
[v5.second.connections]
connection_timeout_ms = 1000
max_payload_size = 1024
max_inflight_count = 16
"#
        ),
    )
    .unwrap();
    let output = timeout(
        Duration::from_secs(5),
        Command::new(env!("CARGO_BIN_EXE_rumqttd"))
            .arg("--config")
            .arg(&path)
            .kill_on_drop(true)
            .output(),
    )
    .await;
    std::fs::remove_file(path).unwrap();
    let output = output.unwrap().unwrap();
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(!output.status.success());
    assert!(
        stderr.contains("cannot bind second") && stderr.contains(&addr.to_string()),
        "{stderr}"
    );
    assert!(!stderr.contains("panicked"), "{stderr}");
}
