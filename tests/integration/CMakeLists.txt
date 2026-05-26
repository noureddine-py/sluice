# Server tests: a real Broker on a scratch data directory behind a real Server
# on 127.0.0.1, driven over TCP by a small client built on the protocol codecs.
rivet_add_gtest(rivet_server_test
  LABEL integration
  TIMEOUT 120
  SOURCES
    server/audit_review_test.cpp
    server/audit_test.cpp
    server/conversions_test.cpp
    server/daemon_security_test.cpp
    server/dispatcher_test.cpp
    server/limits_test.cpp
    server/quota_policy_test.cpp
    server/quotas_test.cpp
    server/security_test.cpp
    server/server_test.cpp
    server/tls_test.cpp
    support/test_certs.cpp
    support/test_client.cpp
  LIBS rivet_daemon rivet_server rivet_test_support)
