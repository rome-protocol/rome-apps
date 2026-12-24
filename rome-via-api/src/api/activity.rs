/// Activity stats: 24 h counts, tx/s, peak and a 30-minute sparkline, from the per-minute rollup.
///
/// GET /api/v1/stats/activity
///
/// The rollup table `rome_via.activity_minute` (migration 0240) is kept by rome-via-enrich's
/// `throughput_record` worker while its `activity_rollup` switch is on. A request is one primary-key
/// range read of at most 1,441 rows plus one lookup of the record window; the answer is cached
/// 15 s (stale-while-revalidate) in Redis.
use axum::{extract::State, response::IntoResponse, Json};
use sqlx::Row;

use crate::{
    api::models::{ActivityStats, SparkPoint},
    error::AppError,
    state::AppState,
};

/// Freshness of the cached answer.
const ACTIVITY_TTL_SECS: u64 = 15;
/// The 24 h window.
const DAY_SECS: i64 = 86_400;
/// The window of tx/s.
const HOUR_SECS: i64 = 3_600;
/// Buckets of the sparkline.
const SPARK_MINUTES: i64 = 30;
/// With `activity_stale_guard` on, the rollup lag in seconds past which the answer is 404.
pub const MAX_ROLLUP_LAG_SECS: i64 = 300;

/// Start of the minute a unix-seconds time falls in.
fn minute_of(ts: i64) -> i64 {
    ts - ts.rem_euclid(60)
}

fn iso(ts: i64) -> String {
    chrono::DateTime::from_timestamp(ts, 0)
        .unwrap_or_default()
        .format("%Y-%m-%dT%H:%M:%SZ")
        .to_string()
}

/// The sparkline: the `SPARK_MINUTES` complete minutes before `now`'s minute, oldest first, a
/// minute with no rollup row counted as 0 txs. `rows` are `(minute_ts, txs)`.
pub fn sparkline(rows: &[(i64, i64)], now: i64) -> Vec<SparkPoint> {
    let current = minute_of(now);
    (1..=SPARK_MINUTES)
        .rev()
        .map(|back| {
            let t = current - back * 60;
            let txs = rows
                .iter()
                .find(|(m, _)| *m == t)
                .map(|(_, txs)| *txs)
                .unwrap_or(0);
            SparkPoint { t, txs }
        })
        .collect()
}

/// The whole answer at `now` (unix seconds) from the rollup. `Ok(None)` when the rollup holds no
/// row of the last 24 h: it was never filled (or the switch is off), and zeros would be a lie.
pub async fn compute(
    db: &sqlx::PgPool,
    chain_id: i64,
    now: i64,
) -> Result<Option<ActivityStats>, AppError> {
    compute_with(db, chain_id, now, false).await
}

/// The time the rollup's lag is measured against: the stamp of the newest block at or below the
/// slot via-sync has copied for `evm_tx` and `eth_block_txs` (its tx cursors stop at the last tx
/// slot, so an idle chain's rollup cannot pass it), at most `now`. `now` when that is unknown.
async fn lag_reference(db: &sqlx::PgPool, chain_id: i64, now: i64) -> Result<i64, AppError> {
    let cursors: Vec<i64> = sqlx::query_scalar(
        "SELECT last_synced_slot FROM rome_via.sync_cursors
         WHERE chain_id = $1 AND table_name IN ('evm_tx', 'eth_block_txs')",
    )
    .bind(chain_id)
    .fetch_all(db)
    .await?;
    let (2, Some(watermark)) = (cursors.len(), cursors.iter().copied().min()) else {
        return Ok(now);
    };
    let stamp: Option<i64> = sqlx::query_scalar::<_, Option<i64>>(
        "SELECT params_block_timestamp::BIGINT FROM rome_via.eth_block
         WHERE chain_id = $1 AND slot_number <= $2
         ORDER BY slot_number DESC, slot_block_idx DESC LIMIT 1",
    )
    .bind(chain_id)
    .bind(watermark)
    .fetch_optional(db)
    .await?
    .flatten();
    Ok(stamp.map_or(now, |t| t.min(now)))
}

/// True when the rollup, whose newest minute is `newest`, is behind by more than the bound.
fn rollup_is_stale(now: i64, newest: i64) -> bool {
    now - (newest + 60) > MAX_ROLLUP_LAG_SECS
}

/// [`compute`] with `stale_guard` (`[features] activity_stale_guard`): a rollup more than
/// `MAX_ROLLUP_LAG_SECS` behind the sync watermark (the clock when none) answers `Ok(None)` like
/// an empty one, not stale numbers.
pub async fn compute_with(
    db: &sqlx::PgPool,
    chain_id: i64,
    now: i64,
    stale_guard: bool,
) -> Result<Option<ActivityStats>, AppError> {
    let current = minute_of(now);
    let day_from = current - DAY_SECS + 60;
    let hour_from = current - HOUR_SECS + 60;

    let agg = sqlx::query(
        r#"
        SELECT COALESCE(SUM(txs), 0)::BIGINT                                          AS txs_24h,
               COALESCE(SUM(app_txs), 0)::BIGINT                                      AS app_txs_24h,
               COALESCE(SUM(evm_blocks), 0)::BIGINT                                   AS evm_blocks_24h,
               COALESCE(SUM(txs) FILTER (WHERE minute_ts >= $3), 0)::BIGINT           AS txs_1h,
               COALESCE(SUM(app_txs) FILTER (WHERE minute_ts >= $3), 0)::BIGINT       AS app_txs_1h,
               MAX(minute_ts)                                                         AS newest,
               COUNT(*)::BIGINT                                                       AS n
        FROM rome_via.activity_minute
        WHERE chain_id = $1 AND minute_ts >= $2
        "#,
    )
    .bind(chain_id)
    .bind(day_from)
    .bind(hour_from)
    .fetch_one(db)
    .await?;

    let n: i64 = agg.try_get::<Option<i64>, _>("n")?.unwrap_or(0);
    let newest: Option<i64> = agg.try_get::<Option<i64>, _>("newest")?;
    let Some(newest) = newest.filter(|_| n > 0) else {
        return Ok(None);
    };
    let reference = if stale_guard { lag_reference(db, chain_id, now).await? } else { now };
    if stale_guard && rollup_is_stale(reference, newest) {
        return Ok(None);
    }

    let spark_from = current - SPARK_MINUTES * 60;
    let spark_rows: Vec<(i64, i64)> = sqlx::query(
        r#"
        SELECT minute_ts, txs
        FROM rome_via.activity_minute
        WHERE chain_id = $1 AND minute_ts >= $2 AND minute_ts < $3
        ORDER BY minute_ts
        "#,
    )
    .bind(chain_id)
    .bind(spark_from)
    .bind(current)
    .fetch_all(db)
    .await?
    .iter()
    .map(|r| {
        (
            r.try_get::<i64, _>("minute_ts").unwrap_or(0),
            r.try_get::<i64, _>("txs").unwrap_or(0),
        )
    })
    .collect();

    // The record window (rank 1 of the 10 persisted ones) and when it ended.
    let peak = sqlx::query(
        "SELECT total_tps, to_block FROM rome_via.throughput_peak_windows
         WHERE chain_id = $1 ORDER BY rank LIMIT 1",
    )
    .bind(chain_id)
    .fetch_optional(db)
    .await?;
    let (peak_tps, peak_at) = match peak {
        Some(r) => {
            let tps: f64 = r.try_get::<f64, _>("total_tps").unwrap_or(0.0);
            let to_block: i64 = r.try_get::<i64, _>("to_block").unwrap_or(0);
            let ts: Option<String> = sqlx::query_scalar::<_, Option<String>>(
                "SELECT params_block_timestamp::BIGINT::TEXT FROM rome_via.eth_block
                 WHERE chain_id = $1 AND params_number = $2 LIMIT 1",
            )
            .bind(chain_id)
            .bind(to_block)
            .fetch_optional(db)
            .await?
            .flatten();
            (
                Some(tps),
                ts.and_then(|s| s.parse::<i64>().ok()).map(iso),
            )
        }
        None => (None, None),
    };

    let txs_1h: i64 = agg.try_get::<Option<i64>, _>("txs_1h")?.unwrap_or(0);
    let app_txs_1h: i64 = agg.try_get::<Option<i64>, _>("app_txs_1h")?.unwrap_or(0);
    Ok(Some(ActivityStats {
        txs_24h: agg.try_get::<Option<i64>, _>("txs_24h")?.unwrap_or(0),
        app_txs_24h: agg.try_get::<Option<i64>, _>("app_txs_24h")?.unwrap_or(0),
        evm_blocks_24h: agg.try_get::<Option<i64>, _>("evm_blocks_24h")?.unwrap_or(0),
        tps_1h: txs_1h as f64 / HOUR_SECS as f64,
        app_tps_1h: app_txs_1h as f64 / HOUR_SECS as f64,
        peak_tps,
        peak_at,
        sparkline: sparkline(&spark_rows, now),
        as_of: iso(newest),
        rollup_lag_secs: (reference - (newest + 60)).max(0),
    }))
}

/// GET /api/v1/stats/activity — 24 h counts, tx/s over the last hour, record tx/s and a
/// 30-minute sparkline. 404 while `[features] activity_stats` is off, and while the rollup holds
/// nothing yet.
#[utoipa::path(
    get,
    path = "/api/v1/stats/activity",
    responses(
        (status = 200, description = "Activity stats from the per-minute rollup"),
        (status = 404, description = "Switched off, or the rollup is empty", body = crate::error::ProblemJson),
        (status = 500, description = "Internal error", body = crate::error::ProblemJson)
    ),
    tag = "stats"
)]
pub async fn activity(State(state): State<AppState>) -> Result<impl IntoResponse, AppError> {
    if !state.features.activity_stats {
        return Err(AppError::NotFound("activity stats are not enabled".to_string()));
    }
    let chain_id = state.chain_id;
    let db = state.db.clone();
    let stale_guard = state.features.activity_stale_guard;
    let body = crate::cache::cached_json(
        &state,
        &format!("rome_via:stats_activity:{chain_id}"),
        ACTIVITY_TTL_SECS,
        move || async move {
            let stats = compute_with(&db, chain_id, chrono::Utc::now().timestamp(), stale_guard).await?;
            // An empty rollup is cached as JSON null, so a Via without one pays one query per 15 s.
            serde_json::to_value(stats).map_err(|e| AppError::Internal(e.to_string()))
        },
    )
    .await?;
    if body.is_null() {
        return Err(AppError::NotFound("the activity rollup is empty".to_string()));
    }
    Ok(Json(body))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_stale_bound_is_300_s_of_lag_past_the_newest_minute() {
        let newest = 10_020;
        assert!(!rollup_is_stale(newest + 60 + 300, newest), "exactly at the bound is fresh");
        assert!(rollup_is_stale(newest + 60 + 301, newest));
        assert!(!rollup_is_stale(newest, newest), "a rollup ahead of the clock is fresh");
        assert!(!crate::config::Features::default().activity_stale_guard);
    }

    #[test]
    fn minute_of_rounds_down() {
        assert_eq!(minute_of(120), 120);
        assert_eq!(minute_of(179), 120);
        assert_eq!(minute_of(0), 0);
    }

    #[test]
    fn sparkline_is_30_complete_minutes_oldest_first_with_zero_fill() {
        let now = 10_000; // minute 9_960
        let rows = vec![(9_900, 7), (9_840, 3), (8_160, 5), (9_960, 99)];
        let s = sparkline(&rows, now);
        assert_eq!(s.len(), 30);
        assert_eq!(s.last().unwrap().t, 9_900, "the last bar is the last complete minute");
        assert_eq!(s.last().unwrap().txs, 7);
        assert_eq!(s[s.len() - 2], SparkPoint { t: 9_840, txs: 3 });
        assert_eq!(s[s.len() - 3], SparkPoint { t: 9_780, txs: 0 }, "a minute without a row is 0");
        assert_eq!(s[0].t, 9_960 - 30 * 60);
        assert!(s.iter().all(|p| p.t != 9_960), "the current partial minute is not a bar");
        assert!(s.windows(2).all(|w| w[1].t - w[0].t == 60));
    }

    #[test]
    fn the_answer_serializes_with_the_names_the_ui_client_reads() {
        let a = ActivityStats {
            txs_24h: 1,
            app_txs_24h: 2,
            evm_blocks_24h: 3,
            tps_1h: 0.5,
            app_tps_1h: 0.25,
            peak_tps: Some(9.0),
            peak_at: Some("2026-11-14T00:00:00Z".to_string()),
            sparkline: vec![SparkPoint { t: 60, txs: 4 }],
            as_of: "2026-11-14T00:00:00Z".to_string(),
            rollup_lag_secs: 0,
        };
        let v = serde_json::to_value(&a).unwrap();
        for k in [
            "txs24h",
            "appTxs24h",
            "evmBlocks24h",
            "tps1h",
            "appTps1h",
            "peakTps",
            "peakAt",
            "sparkline",
            "asOf",
            "rollupLagSecs",
        ] {
            assert!(v.get(k).is_some(), "missing {k}");
        }
        assert_eq!(v["sparkline"][0]["t"], 60);
        assert_eq!(v["sparkline"][0]["txs"], 4);
    }
}
