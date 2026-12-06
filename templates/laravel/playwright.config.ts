import { defineConfig, devices } from '@playwright/test';

const port = Number(process.env.E2E_PORT ?? 8123);

// The app is served from a fresh SQLite database with the seeded test user, the `echo` model
// (no API key needed) and the built frontend (`npm run build` first).
export default defineConfig({
    testDir: 'e2e',
    fullyParallel: false,
    forbidOnly: Boolean(process.env.CI),
    retries: 0,
    reporter: process.env.CI ? [['list'], ['html', { open: 'never' }]] : 'list',
    use: {
        baseURL: `http://127.0.0.1:${port}`,
        trace: 'off',
    },
    projects: [{ name: 'chromium', use: { ...devices['Desktop Chrome'] } }],
    webServer: {
        command: `cargo run --quiet -- migrate:fresh --seed --force && cargo run --quiet -- serve --host 127.0.0.1 --port ${port}`,
        url: `http://127.0.0.1:${port}/up`,
        reuseExistingServer: false,
        timeout: 600_000,
        stdout: 'pipe',
        env: {
            APP_ENV: 'local',
            APP_DEBUG: 'true',
            // A key for this test server only, never for a deployed app.
            APP_KEY: 'base64:JYn2Cm1i/69/WZ0KphFDaNvGVR+Ko91laAZTRXY05mc=',
            APP_URL: `http://127.0.0.1:${port}`,
            DB_CONNECTION: 'sqlite',
            DATABASE_URL: 'sqlite://storage/app/e2e.sqlite?mode=rwc',
            KRUSTA_MODEL: 'echo',
            QUEUE_CONNECTION: 'sync',
            LOG_LEVEL: 'warn',
        },
    },
});
