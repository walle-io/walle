-- Runs once, when the postgres container first initializes its data directory.
-- This is the documented source setup; walle does not run it (it only creates its replication slot).
\set replicator_password `echo "${WALLE_REPLICATOR_PASSWORD:-walle}"`

-- walle's own state: the system database and the role that owns it.
CREATE ROLE walle LOGIN PASSWORD 'walle';
CREATE DATABASE walle OWNER walle;

-- The source database, the replication role (REPLICATION + SELECT) and the publication.
CREATE DATABASE app;
CREATE ROLE walle_replicator LOGIN REPLICATION PASSWORD :'replicator_password';

\connect app
CREATE TABLE public.orders (id bigint PRIMARY KEY, status text, total numeric);
GRANT SELECT ON public.orders TO walle_replicator;
CREATE PUBLICATION walle_pub FOR TABLE public.orders;
