SELECT 'CREATE DATABASE rainman_test'
WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'rainman_test')\gexec
