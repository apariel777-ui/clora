//! Checks for payload/resource limits and local TLS material generation.

use clor_core::{HardwareCapabilities, NodeRegistration, Priority, Resources, TaskOperation};
use transport::tls::{generate_local_tls, issue_node_tls, read_pem_file, write_local_tls};
use transport::{
    assignment_to_proto, result_to_proto, Limits, NetworkTransport, TaskAssignment, Transport,
};

fn assignment(label: &str, inputs: Vec<clor_core::DataValue>) -> TaskAssignment {
    TaskAssignment {
        task_id: clor_core::TaskId::new("wl/task-0000"),
        workload_id: clor_core::WorkloadId::new("wl"),
        label: label.to_owned(),
        sequence: 0,
        attempt: 1,
        node_id: clor_core::NodeId::new("node-1"),
        operation: TaskOperation::Produce {
            value: clor_core::DataValue::bytes(b"x".to_vec()),
        },
        dependency_ids: Vec::new(),
        inputs,
        requirements: Resources::cpu(1),
        timeout_ms: 1_000,
        priority: Priority::Normal,
    }
}

#[test]
fn registration_limits_reject_excess_resources_and_long_names() {
    let limits = Limits::default();
    let ok = NodeRegistration::new(
        "worker",
        HardwareCapabilities::new(Resources::new(4, 0, 0, 8_192, 50_000, 1_000), "cpu"),
    );
    assert!(limits.validate_registration(&ok).is_ok());

    let too_many_cores = NodeRegistration::new(
        "worker",
        HardwareCapabilities::new(
            Resources::new(limits.max_cpu_cores + 1, 0, 0, 8_192, 50_000, 1_000),
            "cpu",
        ),
    );
    assert!(limits.validate_registration(&too_many_cores).is_err());

    let too_much_memory = NodeRegistration::new(
        "worker",
        HardwareCapabilities::new(
            Resources::new(4, 0, 0, limits.max_memory_mb + 1, 50_000, 1_000),
            "cpu",
        ),
    );
    assert!(limits.validate_registration(&too_much_memory).is_err());

    let long_name = NodeRegistration::new(
        "x".repeat(limits.max_name_chars + 1),
        HardwareCapabilities::new(Resources::new(4, 0, 0, 8_192, 50_000, 1_000), "cpu"),
    );
    assert!(limits.validate_registration(&long_name).is_err());

    let gpu_without_count = NodeRegistration::new(
        "worker",
        HardwareCapabilities::new(Resources::new(4, 0, 1_000, 8_192, 50_000, 1_000), "cpu"),
    );
    assert!(limits.validate_registration(&gpu_without_count).is_err());
}

#[test]
fn availability_must_fit_within_registered_capabilities() {
    let limits = Limits::default();
    let total = Resources::new(4, 0, 0, 8_192, 50_000, 1_000);
    assert!(limits
        .validate_available_resources(&total, &Resources::new(2, 0, 0, 4_096, 25_000, 500))
        .is_ok());
    assert!(limits
        .validate_available_resources(&total, &Resources::new(5, 0, 0, 8_192, 50_000, 1_000))
        .is_err());
    assert!(limits
        .validate_available_resources(
            &total,
            &Resources::new(4, 0, 0, limits.max_memory_mb + 1, 50_000, 1_000)
        )
        .is_err());
}

#[test]
fn assignment_and_result_payload_limits_are_enforced() {
    let limits = Limits {
        max_task_payload_bytes: 128,
        ..Limits::default()
    };
    let small = assignment("ok", Vec::new());
    let mut message = assignment_to_proto("token", &small).unwrap();
    assert!(limits.check_assignment_message(&message).is_ok());

    // A large input pushes the serialized assignment over the payload limit.
    let large_input = clor_core::DataValue::bytes(vec![b'a'; 512]);
    let big = assignment("ok", vec![large_input]);
    let mut big_message = assignment_to_proto("token", &big).unwrap();
    match limits.check_assignment_message(&big_message) {
        Err(reason) => assert!(reason.contains("payload")),
        Ok(()) => panic!("oversized assignment must be rejected"),
    }

    // Timeout must be positive and within the maximum.
    message.timeout_ms = 0;
    assert!(limits.check_assignment_message(&message).is_err());
    message.timeout_ms = limits.max_timeout_ms + 1;
    assert!(limits.check_assignment_message(&message).is_err());

    // Task requirements must fit resource limits.
    let mut high_requirements = assignment("ok", Vec::new());
    high_requirements.requirements = Resources::cpu(limits.max_cpu_cores + 1);
    big_message = assignment_to_proto("token", &high_requirements).unwrap();
    assert!(limits.check_assignment_message(&big_message).is_err());

    let output = clor_core::TaskOutput {
        task_id: clor_core::TaskId::new("wl/task-0000"),
        sequence: 0,
        attempt: 1,
        node_id: clor_core::NodeId::new("node-1"),
        value: clor_core::DataValue::bytes(vec![b'b'; 512]),
    };
    let result = result_to_proto("token", &output, None).unwrap();
    match limits.check_result_message(&result) {
        Err(reason) => assert!(reason.contains("payload")),
        Ok(()) => panic!("oversized result must be rejected"),
    }
}

#[test]
fn network_transport_rejects_oversized_assignment_before_sending() {
    let limits = Limits {
        max_task_payload_bytes: 64,
        ..Limits::default()
    };
    let transport = NetworkTransport::new("token", limits);
    let big = assignment("ok", vec![clor_core::DataValue::bytes(vec![b'a'; 256])]);
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let result = runtime.block_on(transport.dispatch(big));
    match result {
        Err(transport::TransportError::Protocol(reason)) => {
            assert!(reason.contains("limits"), "unexpected reason: {reason}");
        }
        Err(other) => panic!("expected protocol limit error, got {other}"),
        Ok(_) => panic!("oversized assignment must not be dispatched"),
    }
}

#[test]
fn generated_tls_material_contains_ca_and_server_certificate() {
    let bundle = generate_local_tls(&["worker.example", "10.0.0.5"]).expect("TLS material is generated");
    assert!(bundle.ca_pem.contains("BEGIN CERTIFICATE"));
    assert!(bundle.ca_key_pem.contains("PRIVATE KEY"));
    assert!(bundle.cert_pem.contains("BEGIN CERTIFICATE"));
    assert!(bundle.key_pem.contains("PRIVATE KEY"));
    assert!(bundle.node_cert_pem.contains("BEGIN CERTIFICATE"));
    assert!(bundle.node_key_pem.contains("PRIVATE KEY"));

    // The CA key can issue another node certificate.
    let node = issue_node_tls(&bundle.ca_pem, &bundle.ca_key_pem, "worker-extra")
        .expect("node certificate is issued");
    assert!(node.cert_pem.contains("BEGIN CERTIFICATE"));
    assert!(node.key_pem.contains("PRIVATE KEY"));

    let dir = std::env::temp_dir().join(format!("clor-tls-unit-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let paths = write_local_tls(&dir, &["worker.example"]).expect("TLS files are written");
    assert!(paths.ca.is_file());
    assert!(paths.ca_key.is_file());
    assert!(paths.cert.is_file());
    assert!(paths.key.is_file());
    assert!(paths.node_cert.is_file());
    assert!(paths.node_key.is_file());

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        for key in [&paths.ca_key, &paths.key, &paths.node_key] {
            let mode = std::fs::metadata(key).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o600, "{} must be 0600", key.display());
        }
    }

    // Existing files are never overwritten.
    match write_local_tls(&dir, &[]) {
        Err(transport::tls::TlsError::AlreadyExists(_)) => {}
        Err(other) => panic!("expected AlreadyExists, got {other}"),
        Ok(_) => panic!("existing TLS files must not be overwritten"),
    }

    // read_pem_file rejects empty files.
    let empty = dir.join("empty.pem");
    std::fs::write(&empty, "").unwrap();
    assert!(matches!(
        read_pem_file(&empty, 1024),
        Err(transport::tls::TlsError::Empty(_))
    ));
    let _ = std::fs::remove_dir_all(&dir);
}
