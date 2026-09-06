use mqtt_tokio::metrics::ClientMetrics;

#[test]
fn test_client_metrics_counters() {
    let metrics = ClientMetrics::new();
    let snap0 = metrics.snapshot();
    assert_eq!(snap0.packets_sent, 0);
    assert_eq!(snap0.packets_received, 0);
    assert_eq!(snap0.reconnect_attempts, 0);
    assert_eq!(snap0.inflight_publishes, 0);
    assert_eq!(snap0.offline_queue_depth, 0);

    metrics.inc_packets_sent();
    metrics.add_packets_sent(4);
    metrics.inc_packets_received();
    metrics.inc_reconnect_attempts();
    metrics.set_inflight_publishes(3);
    metrics.set_offline_queue_depth(10);

    let snap1 = metrics.snapshot();
    assert_eq!(snap1.packets_sent, 5);
    assert_eq!(snap1.packets_received, 1);
    assert_eq!(snap1.reconnect_attempts, 1);
    assert_eq!(snap1.inflight_publishes, 3);
    assert_eq!(snap1.offline_queue_depth, 10);
}
