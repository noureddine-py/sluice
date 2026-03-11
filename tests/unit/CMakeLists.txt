rivet_add_gtest(rivet_base_test
  LABEL unit
  SOURCES
    base/bytes_test.cpp
    base/checked_test.cpp
    base/clock_test.cpp
    base/crc32c_test.cpp
    base/result_test.cpp
  LIBS rivet_base rivet_test_support)

rivet_add_gtest(rivet_io_test
  LABEL unit
  SOURCES
    io/posix_file_system_test.cpp
  LIBS rivet_io rivet_test_support)

rivet_add_gtest(rivet_record_test
  LABEL unit
  SOURCES
    record/batch_format_test.cpp
    record/compression_test.cpp
  LIBS rivet_record)

rivet_add_gtest(rivet_storage_test
  LABEL unit
  SOURCES
    storage/checkpoint_recovery_test.cpp
    storage/offset_index_test.cpp
    storage/partition_log_test.cpp
    storage/recovery_checkpoint_test.cpp
    storage/repair_apply_test.cpp
    storage/repair_plan_test.cpp
    storage/retention_concurrency_test.cpp
    storage/segment_gap_test.cpp
    storage/segment_test.cpp
  LIBS rivet_storage rivet_test_support)

rivet_add_gtest(rivet_catalog_test
  LABEL unit
  SOURCES
    catalog/catalog_test.cpp
    catalog/metadata_codec_test.cpp
  LIBS rivet_catalog rivet_test_support)

rivet_add_gtest(rivet_protocol_test
  LABEL unit
  SOURCES
    protocol/admin_messages_test.cpp
    protocol/allocation_probe.cpp
    protocol/auth_messages_test.cpp
    protocol/body_codec_test.cpp
    protocol/envelope_test.cpp
    protocol/frame_decoder_test.cpp
    protocol/frame_test.cpp
    protocol/group_messages_test.cpp
    protocol/hello_test.cpp
    protocol/message_samples.cpp
    protocol/partition_messages_test.cpp
    protocol/producer_messages_test.cpp
    protocol/status_messages_test.cpp
    protocol/topic_messages_test.cpp
  LIBS rivet_protocol)

rivet_add_gtest(rivet_consumer_test
  LABEL unit
  SOURCES
    consumer/group_coordinator_test.cpp
  LIBS rivet_consumer rivet_test_support)

rivet_add_gtest(rivet_fault_injection_test
  LABEL unit
  SOURCES
    io/fault_injection_file_system_test.cpp
  LIBS rivet_io rivet_test_support)

rivet_add_gtest(rivet_broker_test
  LABEL unit
  SOURCES
    broker/broker_test.cpp
    broker/partition_worker_test.cpp
    broker/producer_state_test.cpp
  LIBS rivet_broker rivet_test_support)

rivet_add_gtest(rivet_observability_test
  LABEL unit
  SOURCES
    observability/http_endpoint_test.cpp
    observability/log_test.cpp
    observability/metrics_test.cpp
  LIBS rivet_observability)

rivet_add_gtest(rivet_config_test
  LABEL unit
  SOURCES
    config/config_test.cpp
  LIBS rivet_config)
target_compile_definitions(rivet_config_test PRIVATE RIVET_SOURCE_DIR="${PROJECT_SOURCE_DIR}")

rivet_add_gtest(rivet_daemon_test
  LABEL integration
  SOURCES
    daemon/daemon_test.cpp
  LIBS rivet_daemon rivet_test_support)

rivet_add_gtest(rivet_security_test
  LABEL unit
  SOURCES
    security/acl_test.cpp
    security/credentials_test.cpp
    security/token_test.cpp
  LIBS rivet_security)
