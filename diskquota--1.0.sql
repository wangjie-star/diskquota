/* contrib/diskquota/diskquota--1.0.sql */

-- complain if script is sourced in psql, rather than via CREATE EXTENSION
\echo Use "CREATE EXTENSION diskquota" to load this file. \quit

CREATE SCHEMA diskquota;

-- Configuration table
create table diskquota.quota_config (
  targetOid oid,
  quotatype int,
  quotalimitMB int8,
  minlimitMB int8 default -1,
  PRIMARY KEY(targetOid, quotatype)
);

SELECT pg_catalog.pg_extension_config_dump('diskquota.quota_config', '');

-- Set a hard disk quota for a schema.
CREATE FUNCTION diskquota.set_schema_quota(text, text)
RETURNS void STRICT
AS 'MODULE_PATHNAME'
LANGUAGE C;

-- Set a hard disk quota for a role.
CREATE FUNCTION diskquota.set_role_quota(text, text)
RETURNS void STRICT
AS 'MODULE_PATHNAME'
LANGUAGE C;

-- Reserve a minimum amount of disk space for a schema.
CREATE FUNCTION diskquota.set_schema_min_quota(text, text)
RETURNS void STRICT
AS 'MODULE_PATHNAME'
LANGUAGE C;

-- Reserve a minimum amount of disk space for a role.
CREATE FUNCTION diskquota.set_role_min_quota(text, text)
RETURNS void STRICT
AS 'MODULE_PATHNAME'
LANGUAGE C;

-- Ask the launcher to start the worker for this database.
CREATE FUNCTION diskquota.diskquota_start_worker()
RETURNS void STRICT
AS 'MODULE_PATHNAME'
LANGUAGE C;

-- Report schema quota limits and current schema usage.
CREATE VIEW diskquota.show_schema_quota_view AS
SELECT pg_namespace.nspname as schema_name, pg_class.relnamespace as schema_oid, quota.quotalimitMB as quota_in_mb, sum(pg_total_relation_size(pg_class.oid)) as nspsize_in_bytes
FROM pg_namespace, pg_class, diskquota.quota_config as quota
WHERE pg_class.relnamespace = quota.targetoid and pg_class.relnamespace = pg_namespace.oid and quota.quotatype=0
GROUP BY pg_class.relnamespace, pg_namespace.nspname, quota.quotalimitMB;

-- Report configured schema minimum quotas.
CREATE VIEW diskquota.show_schema_min_quota_view AS
SELECT pg_namespace.nspname as schema_name, quota.targetoid as schema_oid, quota.minlimitMB as min_quota_in_mb
FROM pg_namespace, diskquota.quota_config as quota
WHERE quota.targetoid = pg_namespace.oid and quota.quotatype=0 and quota.minlimitMB > 0;

-- Report role quota limits and current role-owned relation usage.
CREATE VIEW diskquota.show_role_quota_view AS
SELECT pg_roles.rolname as role_name, pg_class.relowner as role_oid, quota.quotalimitMB as quota_in_mb, sum(pg_total_relation_size(pg_class.oid)) as rolsize_in_bytes
FROM pg_roles, pg_class, diskquota.quota_config as quota
WHERE pg_class.relowner = quota.targetoid and pg_class.relowner = pg_roles.oid and quota.quotatype=1
GROUP BY pg_class.relowner, pg_roles.rolname, quota.quotalimitMB;

-- Report configured role minimum quotas.
CREATE VIEW diskquota.show_role_min_quota_view AS
SELECT pg_roles.rolname as role_name, quota.targetoid as role_oid, quota.minlimitMB as min_quota_in_mb
FROM pg_roles, diskquota.quota_config as quota
WHERE pg_roles.oid = quota.targetoid and quota.quotatype=1 and quota.minlimitMB > 0;

SELECT diskquota.diskquota_start_worker();
DROP FUNCTION diskquota.diskquota_start_worker();
