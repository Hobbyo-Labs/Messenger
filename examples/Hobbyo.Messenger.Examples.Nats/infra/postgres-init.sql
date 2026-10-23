-- One Postgres server, one database per service (each service owns its data, outbox and inbox).
CREATE DATABASE ordering;
CREATE DATABASE fulfillment;
