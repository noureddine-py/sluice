# SDK tests.
#
# rivet_client_test: the public SDK (Client, Producer, Consumer) against a
# real broker and server on 127.0.0.1 from the integration fixture, over real
# sockets, with a fault-injecting TCP proxy for lost answers and cut
# connections.
rivet_add_gtest(rivet_client_test
  LABEL integration
  TIMEOUT 120
  SOURCES
    admin_test.cpp
    client_failure_test.cpp
    client_test.cpp
    consumer_test.cpp
    idempotent_producer_test.cpp
    producer_test.cpp
    support/fault_proxy.cpp
    tls_test.cpp
    ../integration/support/test_certs.cpp
    ../integration/support/test_client.cpp
  LIBS rivet_client rivet_server rivet_test_support)

# rivet_client_unit_test: SDK internals that need no server (the connect
# deadline cases use loopback ports with nothing behind them).
rivet_add_gtest(rivet_client_unit_test
  LABEL unit
  SOURCES
    client_unit_test.cpp
    connect_deadline_test.cpp
  LIBS rivet_client rivet_test_support)
