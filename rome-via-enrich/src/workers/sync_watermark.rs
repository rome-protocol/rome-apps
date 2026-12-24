//! The slot via-sync has copied through, shared by the workers that must not read past it.

use sqlx::PgPool;

/// The slot the tail may read up to: the lower of what via-sync has copied for `evm_tx` and for
/// `eth_block_txs` (it advances the two separately, so one can be a slot ahead of the other for a
/// cycle). `None` when either has no recorded slot.
pub async fn load_tail_synced_to(pool: &PgPool, chain_id: i64) -> Result<Option<i64>, sqlx::Error> {
    let rows: Vec<(String, i64)> = sqlx::query_as(
        "SELECT table_name, last_synced_slot FROM rome_via.sync_cursors
         WHERE chain_id = $1 AND table_name IN ('evm_tx', 'eth_block_txs')",
    )
    .bind(chain_id)
    .fetch_all(pool)
    .await?;
    Ok(if rows.len() == 2 { rows.iter().map(|r| r.1).min() } else { None })
}
