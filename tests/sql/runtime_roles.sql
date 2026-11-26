\getenv parity_test_password PGPASSWORD
CREATE ROLE parity_test_ingest LOGIN PASSWORD :'parity_test_password';
CREATE ROLE parity_test_app LOGIN PASSWORD :'parity_test_password';
GRANT parity_ingest TO parity_test_ingest;
GRANT parity_app TO parity_test_app;
