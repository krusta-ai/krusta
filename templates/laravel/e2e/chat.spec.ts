import { expect, type Page, test } from '@playwright/test';

/** Logs in as the user from `database/seeders/mod.rs`. */
async function logIn(page: Page) {
    await page.goto('/login');
    await page.getByLabel('Email').fill('test@example.com');
    await page.getByLabel('Password').fill('password');
    await page.getByRole('button', { name: 'Log in' }).click();
    await expect(page).toHaveURL(/\/chat$/);
}

async function send(page: Page, text: string) {
    await page.getByRole('textbox', { name: 'Write a message' }).fill(text);
    await page.getByRole('button', { name: 'Send' }).click();
}

const assistantTurns = (page: Page) => page.locator('.krusta-chat__turn[data-role="assistant"]');

test('guests are sent to the login page', async ({ page }) => {
    await page.goto('/chat');
    await expect(page).toHaveURL(/\/login$/);
});

test('a user chats with the agent over a streamed run and finds the history after a reload', async ({ page }) => {
    await logIn(page);

    const run = page.waitForResponse(
        (response) =>
            response.url().endsWith('/krusta/v1/agents/assistant/runs') && response.request().method() === 'POST',
    );
    await send(page, 'hello from the starter kit');

    // The run streams over Server-Sent Events through the app's own routes.
    expect((await run).headers()['content-type']).toContain('text/event-stream');
    await expect(assistantTurns(page).last()).toHaveAttribute('data-status', 'completed');
    await expect(assistantTurns(page).last()).toHaveText('hello from the starter kit');

    // The thread is stored in the app's database, so a new page load shows it.
    await page.reload();
    await expect(page.locator('.krusta-chat__turn[data-role="user"]').last()).toHaveText('hello from the starter kit');
    await expect(assistantTurns(page).last()).toHaveText('hello from the starter kit');

    await send(page, 'and a second message');
    await expect(assistantTurns(page)).toHaveCount(2);
    await expect(assistantTurns(page).last()).toHaveText('and a second message');
});

test('the agent sends feedback only after the user approves it', async ({ page }) => {
    await logIn(page);
    const approval = page.getByRole('region', { name: 'Approval needed' });

    // The echo model calls the tool a message names after a slash; the tool needs approval.
    await send(page, '/send_feedback {"message": "Nice app"}');
    await expect(assistantTurns(page).last()).toHaveAttribute('data-status', 'suspended');
    await approval.getByRole('button', { name: 'Approve' }).click();
    await expect(assistantTurns(page).last()).toHaveAttribute('data-status', 'completed');
    await expect(assistantTurns(page).last()).toContainText('The tool answered: {"sent":true}');
    await expect(approval).toHaveCount(0);

    await send(page, '/send_feedback {"message": "Never mind"}');
    await approval.getByRole('button', { name: 'Reject' }).click();
    await expect(assistantTurns(page).last()).toHaveAttribute('data-status', 'completed');
    await expect(assistantTurns(page).last()).toContainText(
        'The tool failed: a person declined this call of `send_feedback`',
    );
});

test('a new user starts with an empty chat of their own', async ({ page }) => {
    await page.goto('/register');
    await page.getByLabel('Name').fill('Bia');
    await page.getByLabel('Email').fill(`bia-${Date.now()}@example.com`);
    await page.getByLabel('Password', { exact: true }).fill('a-long-password-1');
    await page.getByLabel('Confirm password').fill('a-long-password-1');
    await page.getByRole('button', { name: 'Sign up' }).click();

    await expect(page).toHaveURL(/\/chat$/);
    await expect(page.locator('.krusta-chat__turn')).toHaveCount(0);

    await page.getByRole('button', { name: 'Log out' }).click();
    await expect(page).toHaveURL(/\/$/);
    await page.goto('/chat');
    await expect(page).toHaveURL(/\/login$/);
});
