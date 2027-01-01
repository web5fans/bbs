use color_eyre::Result;
use sea_query::{ColumnDef, Expr, PostgresQueryBuilder};
use sqlx::{Executor, PgPool, query};

/// The highest relay firehose sequence number this app has processed.
///
/// When the subscription is opened with `?cursor=<seq>` the relay replays
/// everything written after that point before switching to live delivery,
/// so records created while the app was down or the firehose connection was
/// broken are recovered instead of silently lost. The cursor is persisted
/// here so it survives restarts.
pub(crate) struct SubscriptionCursor;

impl SubscriptionCursor {
    pub async fn init(db: &PgPool) -> Result<()> {
        let sql = sea_query::Table::create()
            .if_not_exists()
            .table("subscription_cursor")
            .col(ColumnDef::new("id").integer().not_null().primary_key())
            .col(ColumnDef::new("seq").big_integer().not_null())
            .col(
                ColumnDef::new("updated")
                    .timestamp_with_time_zone()
                    .not_null()
                    .default(Expr::current_timestamp()),
            )
            .build(PostgresQueryBuilder);
        db.execute(query(&sql)).await?;

        Ok(())
    }

    /// The last processed sequence number, or `None` when nothing has been
    /// processed yet (fresh database) — in that case the consumer starts
    /// from live events only, as before.
    pub async fn get(db: &PgPool) -> Result<Option<i64>> {
        let row: Option<(i64,)> =
            sqlx::query_as("SELECT seq FROM subscription_cursor WHERE id = 1")
                .fetch_optional(db)
                .await?;
        Ok(row.map(|(seq,)| seq))
    }

    /// Record that sequence `seq` has been processed.
    ///
    /// The cursor never moves backwards: replayed events may carry older
    /// sequence numbers than the current position.
    pub async fn advance(db: &PgPool, seq: i64) -> Result<()> {
        sqlx::query(
            "INSERT INTO subscription_cursor (id, seq, updated) \
             VALUES (1, $1, now()) \
             ON CONFLICT (id) DO UPDATE \
             SET seq = greatest(subscription_cursor.seq, excluded.seq), updated = now()",
        )
        .bind(seq)
        .execute(db)
        .await?;

        Ok(())
    }
}
