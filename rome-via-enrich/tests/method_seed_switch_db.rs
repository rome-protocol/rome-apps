// Integration test for the `extended_method_seed` switch on `seed_static`.
//
// Off: `method_signatures` gets the same rows as before the switch existed, so
// none of the extended-only selectors (DEX router, bridge, price book,
// token contracts, ...) appear. On: those selectors are seeded too, with
// `source = 'seed'`, and rows from the older tables are untouched.
//
// Requires HERCULES_TEST_DATABASE_URL pointing at a throwaway/dev Postgres,
// like the other *_db.rs tests. `method_signatures` has no chain_id, so the
// test removes the selectors it checks before and after. Skips cleanly when unset.

use rome_via_enrich::workers::method_decoder::seed_static;
use sqlx::postgres::PgPoolOptions;

fn test_db_url() -> Option<String> {
    std::env::var("HERCULES_TEST_DATABASE_URL").ok()
}

async fn setup_schema(pool: &sqlx::PgPool) {
    let mut sync_migrator = sqlx::migrate!("../rome-via-sync/migrations");
    sync_migrator.set_ignore_missing(true);
    sync_migrator.run(pool).await.expect("rome-via-sync migrations");

    let mut enrich_migrator = sqlx::migrate!("../rome-via-enrich/migrations");
    enrich_migrator.set_ignore_missing(true);
    enrich_migrator.run(pool).await.expect("rome-via-enrich migrations");
}

// Selectors that only the extended table carries.
const EXTENDED_ONLY: &[(&str, &str)] = &[
    ("0x5e348ee3", "swap(bytes32,bool,uint64,uint64,uint128,bytes32[])"),
    ("0xb6f10af6", "ensureBridgeAta(bytes32)"),
    ("0xa4eed2ad", "registerFeed(bytes32,bytes32,uint256,string,uint256)"),
];

async fn remove(pool: &sqlx::PgPool) {
    let selectors: Vec<&str> = EXTENDED_ONLY.iter().map(|(s, _)| *s).collect();
    sqlx::query("DELETE FROM rome_via.method_signatures WHERE selector = ANY($1)")
        .bind(&selectors)
        .execute(pool)
        .await
        .expect("remove extended selectors");
}

async fn row(pool: &sqlx::PgPool, selector: &str) -> Option<(String, String)> {
    sqlx::query_as("SELECT signature, source FROM rome_via.method_signatures WHERE selector = $1")
        .bind(selector)
        .fetch_optional(pool)
        .await
        .expect("select")
}

#[tokio::test]
async fn switch_off_skips_and_switch_on_seeds_the_extended_selectors() {
    let Some(url) = test_db_url() else {
        eprintln!("SKIP: HERCULES_TEST_DATABASE_URL unset");
        return;
    };
    let pool = PgPoolOptions::new().max_connections(2).connect(&url).await.expect("connect");
    setup_schema(&pool).await;
    remove(&pool).await;

    // Off: the older tables are seeded, the extended selectors are not.
    seed_static(&pool, false).await.expect("seed off");
    for (sel, _) in EXTENDED_ONLY {
        assert_eq!(row(&pool, sel).await, None, "{sel} must not be seeded with the switch off");
    }
    // A selector from the hand-typed table is there.
    assert_eq!(
        row(&pool, "0xa9059cbb").await,
        Some(("transfer(address,uint256)".to_string(), "seed".to_string()))
    );

    // On: the extended selectors are seeded as 'seed' rows.
    seed_static(&pool, true).await.expect("seed on");
    for (sel, sig) in EXTENDED_ONLY {
        assert_eq!(
            row(&pool, sel).await,
            Some((sig.to_string(), "seed".to_string())),
            "{sel} must be seeded with the switch on"
        );
    }
    // The older rows are unchanged.
    assert_eq!(
        row(&pool, "0xa9059cbb").await,
        Some(("transfer(address,uint256)".to_string(), "seed".to_string()))
    );

    remove(&pool).await;
}
