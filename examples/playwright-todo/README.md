# Example: Playwright tests that leave no trace

A small todo app (Express + `pg`) backed by Postgres through pgrollback, and Playwright tests that add, complete and delete todos in parallel. Each test runs in its own sandbox, so after the run the app and the database are exactly as before, ready for the next run.

Needs Docker and Node 20+. Ports 3000, 5432 and 5433 must be free.

```bash
docker compose up -d --wait
```

Open http://localhost:3000: three todos.

```bash
npm ci
npx playwright install chromium
npm test
```

Four tests run at the same time, each in its own sandbox; two of them add the same todo and both still see only one. Reload http://localhost:3000: still the same three todos. Run `npm test` again: no reset needed.

```bash
npm run check-db   # reads Postgres directly on :5432: only the seed rows
```

Open http://localhost:5433 to see the sandboxes and their queries.

## The two pieces to copy

- [`app/server.js`](app/server.js): a middleware picks a `pg.Pool` per request. With an `x-test-session: <id>` header it connects with `application_name: 'pgrollback_<id>'` (that test's sandbox). Enable it only in test environments.
- [`tests/pgrollback.ts`](tests/pgrollback.ts): a Playwright fixture that gives each test a unique id, sends it as `x-test-session` on every browser request, and ends the sandbox after the test (`POST /api/sessions/close?test_id=<id>`). Import `test` from it instead of `@playwright/test`.

Requests without the header (you, in the browser) go to the sandbox `app`. It is not committed either; `docker compose restart pgrollback` drops it.

```bash
docker compose down -v
```
