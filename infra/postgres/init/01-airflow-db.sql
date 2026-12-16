-- Create the Airflow metadata database owned by the configured PostgreSQL user.
-- The analytics warehouse remains in the separate trustflow database.
SELECT 'CREATE DATABASE airflow'
WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'airflow')\gexec
