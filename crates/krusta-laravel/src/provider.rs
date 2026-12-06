//! The service provider that registers Krusta in a Laravel Rust app.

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
/// It does not build agents at boot: console commands such as `laravel migrate` boot the
/// app too, and building agents there would need model credentials in CI and deploy steps.
/// With a driver feature (`postgres`, `mysql`, `sqlite`) it also adds the package
/// migrations, once the store lands.
#[derive(Debug, Clone, Copy, Default)]
pub struct KrustaServiceProvider;

// Every hook keeps its default for now: the store module adds `register` (migrations).
impl ServiceProvider for KrustaServiceProvider {}
