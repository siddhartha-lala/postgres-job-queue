CREATE TABLE orders(id text PRIMARY KEY);
CREATE TABLE provider_calls(id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY, operation text NOT NULL);
CREATE TABLE receipts(operation text PRIMARY KEY, id uuid DEFAULT gen_random_uuid());
CREATE TABLE faults(job_id uuid PRIMARY KEY, paused boolean NOT NULL DEFAULT false);
