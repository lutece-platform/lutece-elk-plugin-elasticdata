-- liquibase formatted sql
-- changeset elasticdata:create_db_elasticdata.sql
-- preconditions onFail:MARK_RAN onError:WARN
DROP TABLE IF EXISTS elasticdata_indexer_action;
CREATE TABLE  elasticdata_indexer_action (
  id_action int AUTO_INCREMENT NOT NULL,
  id_resource varchar(255) NOT NULL,
  id_task int default 0 NOT NULL,
  id_datasource varchar(255) NOT NULL,
  PRIMARY KEY (id_action)
);

-- changeset elasticdata:create_db_elasticdata.sql-rev1 dbms:!postgresql
-- preconditions onFail:MARK_RAN onError:WARN
-- precondition-sql-check expectedResult:0 SELECT COUNT(*) FROM information_schema.table_constraints WHERE table_schema = database() AND table_name = 'elasticdata_indexer_action' AND constraint_name = 'uk_elasticdata_indexer_action'
-- A single queued action per resource and data source, even when several threads or instances queue it at the same time
ALTER TABLE elasticdata_indexer_action ADD CONSTRAINT uk_elasticdata_indexer_action UNIQUE ( id_resource, id_datasource );

-- changeset elasticdata:create_db_elasticdata.sql-rev1-postgresql dbms:postgresql
-- preconditions onFail:MARK_RAN onError:WARN
-- comment LUT-36310 : the same unique key for PostgreSQL, guarded on the current schema (database() does not exist there); a site where rev1 already ran is marked as ran
-- precondition-sql-check expectedResult:0 SELECT COUNT(*) FROM information_schema.table_constraints WHERE table_schema = current_schema() AND table_name = 'elasticdata_indexer_action' AND constraint_name = 'uk_elasticdata_indexer_action'
ALTER TABLE elasticdata_indexer_action ADD CONSTRAINT uk_elasticdata_indexer_action UNIQUE ( id_resource, id_datasource );
