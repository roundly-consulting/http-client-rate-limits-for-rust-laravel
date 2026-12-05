//! The database store's two tables: one row per recorded request, and one row per limit key
//! (the row an attempt locks, and the adaptive penalty).

use laravel::db::AnyTransaction;

pub async fn migrate(tx: &mut AnyTransaction<'_>) -> laravel::Result<()> {
    tx.schema()
        .create("http_client_rate_limits", |table| {
            table.id();
            // The window series a hit counts toward: "{limit key}:{window}".
            table.string("owner");
            // Request timestamp in milliseconds.
            table.big_integer("hit_at").unsigned().index();
            table.timestamps();
            table.soft_deletes();

            table.index(["owner", "hit_at"]);
        })
        .await?;

    // The unique owner is what makes creating the row race-free.
    tx.schema()
        .create("http_client_rate_limit_owners", |table| {
            table.id();
            table.string("owner").unique();
            // Server-imposed "do not send before" timestamp (ms) for adaptive limiting.
            table.big_integer("penalized_until").unsigned().nullable();
            // Last attempt (ms): the write that takes the lock, and the retention sweep's clock.
            table.big_integer("touched_at").unsigned().default("0").index();
            table.timestamps();
            table.soft_deletes();
        })
        .await
}
