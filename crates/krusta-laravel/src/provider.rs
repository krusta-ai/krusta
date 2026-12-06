//! The service provider that registers Krusta in a Laravel Rust app.

use laravel::container::Registrar;
use laravel::foundation::ServiceProvider;

/// Registers Krusta in a Laravel Rust app.
///
/// Add it in `src/app.rs`:
///
/// ```ignore
/// Application::configure()
///     .with_providers(|providers| {
///         providers.add(krusta_laravel::KrustaServiceProvider);
///     })
/// ```
///
/// With a driver feature (`postgres`, `mysql`, `sqlite`), `register` adds the package
/// migrations, which create the tables of [`LaravelStore`](crate::LaravelStore) when the app
/// runs `laravel migrate`. Without one it registers nothing.
///
/// It does not build agents at boot: console commands such as `laravel migrate` boot the
/// app too, and building agents there would need model credentials in CI and deploy steps.
#[derive(Debug, Clone, Copy, Default)]
pub struct KrustaServiceProvider;

impl ServiceProvider for KrustaServiceProvider {
    fn register(&self, app: &mut Registrar) {
        #[cfg(any(feature = "postgres", feature = "mysql", feature = "sqlite"))]
        app.migrations().add(crate::store::migrations());
        #[cfg(not(any(feature = "postgres", feature = "mysql", feature = "sqlite")))]
        let _ = app;
    }
}
