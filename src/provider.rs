use std::sync::Arc;

use laravel::config::{Config, Env};
use laravel::container::{Container, Registrar};
use laravel::foundation::ServiceProvider;

use crate::{HttpClientRateLimitsConfig, RateLimitError, RateLimitManager, RateLimitsApi, StoreDriver};

laravel::db::migrations!(fn migrations = "database/migrations");

/// Registers the crate: its config, the [`RateLimitsApi`] (a [`RateLimitManager`]) and, with
/// `HTTP_CLIENT_RATE_LIMITS_RUN_MIGRATIONS=true`, the database store's migration.
#[derive(Debug, Clone, Copy, Default)]
pub struct HttpClientRateLimitsServiceProvider;

impl ServiceProvider for HttpClientRateLimitsServiceProvider {
    fn config(&self, config: &mut Config, env: &Env) {
        package_toolkit_for_rust_laravel::configure(config, env);
        config.discover(env!("CARGO_CRATE_NAME"), env);
    }

    fn register(&self, app: &mut Registrar) {
        let config = app.config().section::<HttpClientRateLimitsConfig>().clone();
        if config.run_migrations {
            app.migrations().add(migrations());
        }
        app.instance_as(Arc::new(RateLimitManager::new()) as Arc<dyn RateLimitsApi>);
    }

    // The trait's method is async; checking the settings needs no await.
    #[allow(clippy::unused_async_trait_impl)]
    async fn boot(&self, app: &Container) -> laravel::Result<()> {
        let config = app.config().section::<HttpClientRateLimitsConfig>();
        if config.store == StoreDriver::Redis && !cfg!(feature = "redis") {
            return Err(laravel::Error::msg(
                "HTTP_CLIENT_RATE_LIMITS_STORE=redis needs the `redis` feature of http-client-rate-limits-for-rust-laravel",
            ));
        }
        for (name, profile) in &config.limiters {
            if profile.rate < 1 {
                return Err(RateLimitError::InvalidLimit {
                    max_attempts: i64::from(profile.rate),
                }
                .into());
            }
            if name.is_empty() {
                return Err(laravel::Error::msg("a limiter profile needs a name"));
            }
        }
        Ok(())
    }
}
