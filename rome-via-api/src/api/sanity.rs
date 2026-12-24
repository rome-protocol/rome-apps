/// Data-correctness status: the latest result of each check of rome-via-enrich's `sanity` worker.
///
/// GET /api/v1/stats/sanity
///
/// One primary-key range read of at most a handful of rows of `rome_via.sanity_checks`
/// (migration 0245), no cache needed. The table stays empty while rome-via-enrich's
/// `[features] sanity_checks` is off (and may not exist before enrich's first boot with
/// migration 0245): both answer `{"checks": []}`, not an error.
use axum::{extract::State, response::IntoResponse, Json};
use serde_json::{json, Value};

use crate::{error::AppError, state::AppState};

type Row = (String, String, String, i32, i32, Option<String>, Value, i64, Option<String>, Option<String>);

/// The answer for `chain_id`. A check that never ran is absent.
pub async fn compute(db: &sqlx::PgPool, chain_id: i64) -> Result<Value, AppError> {
    let rows: Result<Vec<Row>, sqlx::Error> = sqlx::query_as(
        "SELECT check_name, severity, status, violations, streak, message, sample_json,
                EXTRACT(EPOCH FROM (NOW() - last_run))::BIGINT,
                to_char(last_run AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS\"Z\"'),
                to_char(last_ok AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS\"Z\"')
         FROM rome_via.sanity_checks
         WHERE chain_id = $1
         ORDER BY check_name",
    )
    .bind(chain_id)
    .fetch_all(db)
    .await;
    let rows = match rows {
        Ok(rows) => rows,
        // 42P01: the table is not there yet.
        Err(sqlx::Error::Database(e)) if e.code().as_deref() == Some("42P01") => Vec::new(),
        Err(e) => return Err(e.into()),
    };
    let checks: Vec<Value> = rows
        .into_iter()
        .map(|(check, severity, status, violations, streak, message, sample, age, last_run, last_ok)| {
            json!({
                "check": check,
                "severity": severity,
                "status": status,
                "violations": violations,
                "streak": streak,
                "message": message,
                "sample": sample,
                "lastRun": last_run,
                "lastRunAgeSecs": age,
                "lastOk": last_ok,
            })
        })
        .collect();
    Ok(json!({ "chainId": chain_id, "checks": checks }))
}

/// GET /api/v1/stats/sanity — the latest per-check status of the data-correctness checks.
#[utoipa::path(
    get,
    path = "/api/v1/stats/sanity",
    responses(
        (status = 200, description = "Latest result of each sanity check (empty while the checks are off)"),
        (status = 500, description = "Internal error", body = crate::error::ProblemJson)
    ),
    tag = "stats"
)]
pub async fn sanity(State(state): State<AppState>) -> Result<impl IntoResponse, AppError> {
    Ok(Json(compute(&state.db, state.chain_id).await?))
}
