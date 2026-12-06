//! `LaravelStore` inside a booted Laravel Rust test app: the provider registers the package
//! migrations, the app runs them on its test database, and the store uses the app's
//! default connection.

#![cfg(feature = "sqlite")]

use krusta_core::connector::{Thread, ThreadStore};
use krusta_core::id::{ResourceId, TenantId};
use krusta_laravel::{KrustaServiceProvider, LaravelStore};
use laravel::Application;

fn app() -> Application {
    Application::configure()
        .for_testing(env!("CARGO_MANIFEST_DIR"))
        .with_env("DB_CONNECTION", "sqlite")
        .with_env("DATABASE_URL", "sqlite::memory:")
        .with_env("DB_MAX_CONNECTIONS", "1")
        .refresh_database()
        .with_providers(|providers| {
            providers.add(KrustaServiceProvider);
        })
        .create()
}

#[laravel::test(app = app)]
async fn store_conforms_on_the_default_connection() {
    let store = LaravelStore::default_connection().unwrap();
    krusta_testkit::store::run_all(|| store.clone()).await;
}

#[laravel::test(app = app)]
async fn store_on_a_named_connection() {
    let store = LaravelStore::connection("sqlite").unwrap();
    let thread = Thread::new(ResourceId::try_from("r1").unwrap());
    store.create_thread(&thread).await.unwrap();
    assert_eq!(
        store
            .get_thread(&TenantId::local(), &thread.id)
            .await
            .unwrap(),
        Some(thread)
    );
}

#[laravel::test(app = app)]
fn unknown_connections_are_invalid_input() {
    let error = LaravelStore::connection("missing").unwrap_err();
    assert_eq!(error.code(), krusta_core::ErrorCode::InvalidInput);
}
