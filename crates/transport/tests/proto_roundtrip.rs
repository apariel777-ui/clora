//! Checks that the Protobuf wire messages round-trip all data needed by the transport.

use clor_core::{
    DataValue, HardwareCapabilities, NodeId, NodeRegistration, Priority, Resources, TaskId,
    TaskOperation, TaskOutput, WorkloadId,
};
use transport::{
    assignment_from_proto, assignment_to_proto, registration_from_proto, registration_to_proto,
    result_from_proto, result_to_proto, TaskAssignment,
};

#[test]
fn task_assignment_round_trips_through_protobuf() {
    let assignment = TaskAssignment {
        task_id: TaskId::new("wl/task-0003"),
        workload_id: WorkloadId::new("wl"),
        label: "join".to_owned(),
        sequence: 3,
        attempt: 2,
        node_id: NodeId::new("node-2"),
        operation: TaskOperation::ConcatDependencies {
            separator: b" ".to_vec(),
        },
        dependency_ids: vec![TaskId::new("wl/task-0000"), TaskId::new("wl/task-0001")],
        inputs: vec![
            DataValue::Bytes(b"hello".to_vec()),
            DataValue::Bytes(b"world".to_vec()),
        ],
        requirements: Resources::new(2, 0, 0, 1_024, 10_000, 500),
        timeout_ms: 2_500,
        priority: Priority::High,
    };

    let message = assignment_to_proto("cluster-token", &assignment).unwrap();
    assert_eq!(message.auth_token, "cluster-token");
    let decoded = assignment_from_proto(&message).unwrap();
    assert_eq!(decoded, assignment);
}

#[test]
fn task_result_and_registration_round_trip_through_protobuf() {
    let output = TaskOutput {
        task_id: TaskId::new("wl/task-0001"),
        sequence: 1,
        attempt: 1,
        node_id: NodeId::new("node-1"),
        value: DataValue::tensor(vec![2, 2], vec![1.0, 2.0, 3.0, 4.0]).unwrap(),
    };
    let message = result_to_proto("token", &output, None).unwrap();
    let (decoded_output, metadata) = result_from_proto(&message).unwrap();
    assert_eq!(decoded_output, output);
    assert!(metadata.is_none());

    let registration = NodeRegistration::new(
        "worker-a",
        HardwareCapabilities::new(Resources::new(8, 1, 8_000, 16_384, 100_000, 1_000), "cpu")
            .with_label("zone", "local"),
    );
    let request = registration_to_proto("token", &registration);
    assert_eq!(registration_from_proto(&request).unwrap(), registration);
}
