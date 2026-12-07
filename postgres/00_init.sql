\set ON_ERROR_STOP on
BEGIN;
\ir scripts/01_star.sql
\ir scripts/02_writer.sql
COMMIT;
