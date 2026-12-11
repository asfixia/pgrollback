import { test as base, expect } from '@playwright/test';
import { randomUUID } from 'node:crypto';

const PGROLLBACK_URL = process.env.PGROLLBACK_URL ?? 'http://localhost:5433';

// Each test gets its own pgrollback sandbox: the app sees the x-test-session header on every
// request the browser makes, and the sandbox is rolled back when the test ends.
export const test = base.extend<{ sessionId: string }>({
  sessionId: async ({}, use, testInfo) => {
    const slug = testInfo.title.toLowerCase().replace(/[^a-z0-9]+/g, '-').slice(0, 30);
    const id = `${slug}-${randomUUID().slice(0, 8)}`;
    await use(id);
    const res = await fetch(`${PGROLLBACK_URL}/api/sessions/close?test_id=${encodeURIComponent(id)}`, { method: 'POST' });
    // 404: the test never touched the database, so there is no sandbox to end.
    if (!res.ok && res.status !== 404) throw new Error(`closing sandbox ${id}: ${res.status} ${await res.text()}`);
  },
  extraHTTPHeaders: async ({ sessionId }, use) => {
    await use({ 'x-test-session': sessionId });
  },
});

export { expect };
