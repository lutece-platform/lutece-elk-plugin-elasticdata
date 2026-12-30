-- liquibase formatted sql
--
-- Brings a database of the released 3.1.0 to 3.1.1. These changes were first written in update_db_elasticdata-3.0.1-3.0.2.sql, after
-- 3.1.0 was built: a database already at 3.1.0 never runs a script whose target is 3.1.0 or below. The guards mark a change that is
-- already there as ran.
--

-- changeset elasticdata:update_db_elasticdata-3.1.0-3.1.1.sql dbms:!postgresql
-- preconditions onFail:MARK_RAN onError:HALT
-- precondition-sql-check expectedResult:0 SELECT COUNT(*) FROM information_schema.table_constraints WHERE table_schema = database() AND table_name = 'elasticdata_indexer_action' AND constraint_name = 'uk_elasticdata_indexer_action'
-- comment guarded copy of update_db_elasticdata-3.0.1-3.0.2.sql, which stays in its script: its released guard read the tables of every schema of the server, so the key was not added when another schema already had it
-- A single queued action per resource and data source: the duplicates queued by concurrent events are removed (the oldest action is kept), then the
-- unique key prevents new ones
DELETE FROM elasticdata_indexer_action WHERE id_action NOT IN ( SELECT id_keep FROM ( SELECT MIN( id_action ) AS id_keep FROM elasticdata_indexer_action GROUP BY id_resource, id_datasource ) keep_rows );
ALTER TABLE elasticdata_indexer_action ADD CONSTRAINT uk_elasticdata_indexer_action UNIQUE ( id_resource, id_datasource );

-- changeset elasticdata:update_db_elasticdata-3.1.0-3.1.1.sql-postgresql dbms:postgresql
-- preconditions onFail:MARK_RAN onError:HALT
-- comment LUT-36310 : the same unique key for PostgreSQL, guarded on the current schema (database() does not exist there); a site where the changeset above already ran is marked as ran
-- precondition-sql-check expectedResult:0 SELECT COUNT(*) FROM information_schema.table_constraints WHERE table_schema = current_schema() AND table_name = 'elasticdata_indexer_action' AND constraint_name = 'uk_elasticdata_indexer_action'
-- comment guarded copy of update_db_elasticdata-3.0.1-3.0.2.sql-postgresql, which stays in its script, for the same reason
DELETE FROM elasticdata_indexer_action WHERE id_action NOT IN ( SELECT id_keep FROM ( SELECT MIN( id_action ) AS id_keep FROM elasticdata_indexer_action GROUP BY id_resource, id_datasource ) keep_rows );
ALTER TABLE elasticdata_indexer_action ADD CONSTRAINT uk_elasticdata_indexer_action UNIQUE ( id_resource, id_datasource );
