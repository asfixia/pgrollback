# Recipes

Playwright and pytest are in the [README](../README.md#use-it-in-your-tests); the complete Playwright setup is [examples/playwright-todo](../examples/playwright-todo).

## Jest with node-postgres

One sandbox per worker, reset after each test:

```js
const { Client } = require('pg');
const db = new Client(`postgresql://u:x@localhost:5433/db?application_name=pgrollback_jest${process.env.JEST_WORKER_ID}`);
beforeAll(() => db.connect());
afterEach(() => db.query('pgrollback rollback'));
afterAll(async () => { await db.query('pgrollback disconnect'); await db.end(); });   // sandbox ends with this connection
```

## Laravel / PHPUnit

`phpunit.xml` sets `DB_PORT=5433` and `DB_APPLICATION_NAME=pgrollback_phpunit`:

```php
// config/database.php, connections.pgsql:  'application_name' => env('DB_APPLICATION_NAME', 'laravel'),
// tests/TestCase.php
protected function tearDown(): void { DB::unprepared('pgrollback rollback'); parent::tearDown(); }
```

## GitHub Actions

Run migrations straight against Postgres (they must persist) and the tests through pgrollback. The image runs as a service container; services take no command, so configure it with `env` only:

```yaml
jobs:
  test:
    runs-on: ubuntu-latest
    services:
      postgres:
        image: postgres:16
        env: { POSTGRES_PASSWORD: postgres }
        ports: ["5432:5432"]
        options: --health-cmd pg_isready --health-interval 5s --health-retries 10
      pgrollback:
        image: ghcr.io/asfixia/pgrollback
        env: { POSTGRES_HOST: postgres, POSTGRES_PASSWORD: postgres }
        ports: ["5433:5433"]
    steps:
      - uses: actions/checkout@v4
      - run: ./migrate.sh   # localhost:5432
      - run: timeout 30 bash -c 'until curl -s localhost:5433/api/sessions > /dev/null; do sleep 1; done'
      - run: ./test.sh      # localhost:5433, application_name=pgrollback_<id>
```

With Docker Compose instead, see the example's [workflow](../.github/workflows/example.yml).
