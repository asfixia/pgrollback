import { test, expect } from './pgrollback';

// Every test starts from the seed (3 todos), whatever the other tests are doing at the same time.
test.beforeEach(async ({ page }) => {
  await page.goto('/');
  await expect(page.getByRole('listitem')).toHaveCount(3);
});

// The same title added by two tests running in parallel: each one sees only its own row.
for (const who of ['Alice', 'Bob']) {
  test(`${who} adds a todo`, async ({ page }) => {
    await page.getByPlaceholder('What needs to be done?').fill('Water the plants');
    await page.getByRole('button', { name: 'Add' }).click();

    await expect(page.getByRole('listitem').filter({ hasText: 'Water the plants' })).toHaveCount(1);
    await expect(page.getByRole('listitem')).toHaveCount(4);
  });
}

test('complete a todo', async ({ page }) => {
  const item = page.getByRole('listitem').filter({ hasText: 'Buy milk' });
  await item.getByRole('button', { name: 'Done' }).click();

  await expect(item).toHaveClass('done');
  await expect(item.getByRole('button', { name: 'Undo' })).toBeVisible();
});

test('delete a todo', async ({ page }) => {
  await page.getByRole('listitem').filter({ hasText: 'Write the report' }).getByRole('button', { name: 'Delete' }).click();

  await expect(page.getByRole('listitem').filter({ hasText: 'Write the report' })).toHaveCount(0);
  await expect(page.getByRole('listitem')).toHaveCount(2);
});
