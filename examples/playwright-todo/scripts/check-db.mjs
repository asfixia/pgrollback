// Reads the real database directly (not through pgrollback) and fails unless it still holds
// exactly the rows from db/init.sql.
import pg from 'pg';

const seed = [
  { id: 1, title: 'Buy milk', done: false },
  { id: 2, title: 'Write the report', done: false },
  { id: 3, title: 'Email the client', done: false },
  { id: 4, title: 'Book the flights', done: false },
  { id: 5, title: 'Renew the license', done: false },
];

const client = new pg.Client({
  connectionString: process.env.DATABASE_URL ?? 'postgres://postgres:postgres@localhost:5432/todos',
});
await client.connect();
const { rows } = await client.query('SELECT id, title, done FROM todos ORDER BY id');
await client.end();

console.table(rows);
if (JSON.stringify(rows) !== JSON.stringify(seed)) {
  console.error('The real database changed: something was committed.');
  process.exit(1);
}
console.log('The real database holds only the seed rows: nothing from the tests was committed.');
