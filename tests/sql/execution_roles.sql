-- Execution fixture credentials never leave the disposable cluster.
\getenv parity_execution_password PARITY_EXECUTION_TEST_WRITER_PASSWORD
\getenv parity_broker_password PARITY_EXECUTION_TEST_BROKER_PASSWORD
CREATE ROLE parity_execution NOLOGIN;
CREATE ROLE parity_test_execution LOGIN PASSWORD :'parity_execution_password';
CREATE ROLE parity_test_broker LOGIN PASSWORD :'parity_broker_password';
GRANT parity_execution TO parity_test_execution;
SELECT format('GRANT CONNECT ON DATABASE %I TO parity_execution',current_database()) \gexec
