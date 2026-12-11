const express = require('express');
const { Pool } = require('pg');

const app = express();
app.use(express.urlencoded({ extended: false }));

// Connection settings come from the standard PG* environment variables (PGHOST, PGPORT, ...).
// A request carrying x-test-session uses that test's pgrollback sandbox; any other request uses "app".
const pools = new Map();
app.use((req, res, next) => {
  const session = req.get('x-test-session');
  const name = session ? 'pgrollback_' + session : 'app';
  if (!pools.has(name)) {
    const pool = new Pool({ application_name: name });
    pool.on('error', () => {}); // ending a sandbox drops its idle connections; the pool reconnects
    pools.set(name, pool);
  }
  req.db = pools.get(name);
  next();
});

const escape = (s) =>
  s.replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' })[c]);

app.get('/', async (req, res) => {
  const { rows } = await req.db.query('SELECT id, title, done FROM todos ORDER BY id');
  const items = rows
    .map(
      (t) => `
    <li class="${t.done ? 'done' : ''}">
      <span>${escape(t.title)}</span>
      <form method="post" action="/todos/${t.id}/toggle"><button>${t.done ? 'Undo' : 'Done'}</button></form>
      <form method="post" action="/todos/${t.id}/delete"><button>Delete</button></form>
    </li>`
    )
    .join('');
  res.send(`<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <title>Todos</title>
  <style>
    body { font-family: system-ui, sans-serif; max-width: 32rem; margin: 2rem auto; padding: 0 1rem; }
    li { display: flex; gap: .5rem; align-items: center; margin: .25rem 0; }
    li span { flex: 1; }
    li.done span { text-decoration: line-through; color: #888; }
  </style>
</head>
<body>
  <h1>Todos</h1>
  <form method="post" action="/todos">
    <input name="title" placeholder="What needs to be done?" required>
    <button>Add</button>
  </form>
  <ul>${items}</ul>
</body>
</html>`);
});

app.post('/todos', async (req, res) => {
  await req.db.query('INSERT INTO todos (title) VALUES ($1)', [req.body.title]);
  res.redirect(303, '/');
});

app.post('/todos/:id/toggle', async (req, res) => {
  await req.db.query('UPDATE todos SET done = NOT done WHERE id = $1', [req.params.id]);
  res.redirect(303, '/');
});

app.post('/todos/:id/delete', async (req, res) => {
  await req.db.query('DELETE FROM todos WHERE id = $1', [req.params.id]);
  res.redirect(303, '/');
});

app.get('/health', async (req, res) => {
  await req.db.query('SELECT 1');
  res.send('ok');
});

const port = process.env.PORT || 3000;
app.listen(port, () => console.log(`todo app on http://localhost:${port}`));
