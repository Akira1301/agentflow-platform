DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'agentflow_readonly') THEN
        CREATE ROLE agentflow_readonly LOGIN PASSWORD 'agentflow_readonly';
    END IF;
END
$$;

ALTER ROLE agentflow_readonly SET default_transaction_read_only = on;
GRANT CONNECT ON DATABASE agentflow TO agentflow_readonly;
GRANT CONNECT ON DATABASE agentflow_test TO agentflow_readonly;

\connect agentflow
GRANT USAGE ON SCHEMA public TO agentflow_readonly;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO agentflow_readonly;
ALTER DEFAULT PRIVILEGES FOR ROLE agentflow IN SCHEMA public
    GRANT SELECT ON TABLES TO agentflow_readonly;

\connect agentflow_test
GRANT USAGE ON SCHEMA public TO agentflow_readonly;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO agentflow_readonly;
ALTER DEFAULT PRIVILEGES FOR ROLE agentflow IN SCHEMA public
    GRANT SELECT ON TABLES TO agentflow_readonly;
