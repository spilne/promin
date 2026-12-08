CREATE OR REPLACE FUNCTION zorya_security_data.zsec_valid_resource(resource text)
RETURNS boolean
LANGUAGE sql
IMMUTABLE
STRICT
PARALLEL SAFE
SET search_path = pg_catalog, zorya_security_data
AS $$
  SELECT resource IN (
    'namespace', 'user', 'service-account', 'agent', 'agent-role', 'skill', 'fragment',
    'toolset', 'mcp-endpoint', 'thread', 'memory', 'approval', 'knowledge', 'connector', 'secret',
    'workflow', 'dag', 'run', 'schedule', 'eval', 'webhook', 'worker', 'audit', 'usage'
  );
$$;

CREATE OR REPLACE FUNCTION zorya_security_data.zsec_valid_permission(resource text, action text)
RETURNS boolean
LANGUAGE sql
IMMUTABLE
STRICT
PARALLEL SAFE
SET search_path = pg_catalog, zorya_security_data
AS $$
  SELECT CASE resource
    WHEN 'namespace' THEN action = ANY (ARRAY['read','create','update','archive'])
    WHEN 'user' THEN action = ANY (ARRAY['read','disable','bind'])
    WHEN 'service-account' THEN action = ANY (ARRAY['read','create','use','rotate','delete'])
    WHEN 'agent' THEN action = ANY (ARRAY['read','create','update','promote','rollback','disable','invoke'])
    WHEN 'agent-role' THEN action = ANY (ARRAY['read','create','update','disable'])
    WHEN 'skill' THEN action = ANY (ARRAY['read','create','update','disable'])
    WHEN 'fragment' THEN action = ANY (ARRAY['read','create','update','disable'])
    WHEN 'toolset' THEN action = ANY (ARRAY['read','create','promote','rollback'])
    WHEN 'mcp-endpoint' THEN action = ANY (ARRAY['read','create','update','delete','promote','invoke'])
    WHEN 'thread' THEN action = ANY (ARRAY['read','send','rename','archive','view-trace'])
    WHEN 'memory' THEN action = ANY (ARRAY['read','write','erase'])
    WHEN 'approval' THEN action = ANY (ARRAY['decide','decide-elevated'])
    WHEN 'knowledge' THEN action = ANY (ARRAY['read','create','update','delete','grant','use','inspect-text'])
    WHEN 'connector' THEN action = ANY (ARRAY['read','register','approve-tools','disable','remove'])
    WHEN 'secret' THEN action = ANY (ARRAY['list','write','delete'])
    WHEN 'workflow' THEN action = ANY (ARRAY['read','create','update'])
    WHEN 'dag' THEN action = ANY (ARRAY['read','create','update'])
    WHEN 'run' THEN action = ANY (ARRAY['read','trigger','cancel','signal'])
    WHEN 'schedule' THEN action = ANY (ARRAY['read','create','update','delete'])
    WHEN 'eval' THEN action = ANY (ARRAY['read','create','run'])
    WHEN 'webhook' THEN action = ANY (ARRAY['read','configure'])
    WHEN 'worker' THEN action = ANY (ARRAY['read','drain'])
    WHEN 'audit' THEN action = ANY (ARRAY['search','export'])
    WHEN 'usage' THEN action = 'read'
    ELSE false
  END;
$$;
