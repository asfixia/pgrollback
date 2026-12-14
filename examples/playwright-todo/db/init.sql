CREATE TABLE todos (
  id    serial PRIMARY KEY,
  title text NOT NULL,
  done  boolean NOT NULL DEFAULT false
);

INSERT INTO todos (title, done) VALUES
  ('Buy milk', false),
  ('Write the report', false),
  ('Email the client', false),
  ('Book the flights', false),
  ('Renew the license', false);
