-- Runs once, when the Postgres volume is first initialised (empty pg_data).
-- Local pytest uses jobqueue_test (.env.test); POSTGRES_DB only creates
-- jobqueue. CI creates its own database and does not use this file.
CREATE DATABASE jobqueue_test;
