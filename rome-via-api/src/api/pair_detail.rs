/// The token pages behind Apps > Bridge (`[features] solgate_pair_detail`):
///
/// - GET /api/v1/apps/bridge/pairs/{originNetwork}/{originAddress}  one Solgate pair
/// - GET /api/v1/apps/bridge/issuer/{controller}?mint=              one issuer-path token
///
/// Both answer from what rome-via-enrich's `solgate_pair_detail` worker stored; a request never
/// calls out. The routes exist only with the switch on.
use axum::{
    extract::{Path, Query, State},
    response::IntoResponse,
    Json,
};
use ethers::types::U256;
use rome_via_classify::pair_detail::{EvmControl, Figure, PairFacts, LIVE_PAIRS_SQL, ZERO_ADDRESS};
use sqlx::{PgPool, Row};
use std::collections::{HashMap, HashSet};

use crate::{
    api::{
        apps::{iso_from_unix, load_balances, network_name, short, solana_ready, BRIDGE_TTL_SECS},
        models::{
            IssuerCounterpart, IssuerFirstSeen, IssuerToken, PairControl, PairDetail, PairEnd,
            PairMadeBridgeable, PairOrigin, PairSupply, PairSupplyRow,
        },
        pair_math::{
            escrow_supply, evm_powers, mint_powers, page_tag, pair_mint_powers, scale_units, supply, Born, CopyInput,
            CopyState, EscrowInputs, Measured, SupplyInputs,
        },
    },
    config::SolgateApiConfig,
    error::AppError,
    state::AppState,
};

/// Native SOL's mint: its supply is not a total.
const WRAPPED_SOL_MINT: &str = "So11111111111111111111111111111111111111112";

fn unknown() -> AppError {
    AppError::NotFound("no such token".to_string())
}

fn config(state: &AppState) -> Result<SolgateApiConfig, AppError> {
    match state.apps.solgate.clone() {
        Some(sg) if state.features.solgate_pair_detail => Ok(sg),
        _ => Err(unknown()),
    }
}

/// A 20-byte address, lowercased.
fn address(s: &str) -> Result<String, AppError> {
    let hex = s.strip_prefix("0x").ok_or_else(unknown)?;
    if hex.len() != 40 || !hex.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(unknown());
    }
    Ok(s.to_ascii_lowercase())
}

fn measured(f: Option<&Figure>) -> Option<Measured> {
    let f = f?;
    Some(Measured {
        amount: U256::from_dec_str(&f.amount).ok()?,
        as_of: f.as_of,
    })
}

/// The stored facts, only once the mint has been read: without it nothing is known about the
/// token's controls.
fn facts_of(v: Option<serde_json::Value>) -> Result<PairFacts, AppError> {
    let facts: PairFacts = v
        .and_then(|v| serde_json::from_value(v).ok())
        .ok_or_else(unknown)?;
    facts.mint.is_some().then_some(facts).ok_or_else(unknown)
}

fn end(end: &str, network_id: Option<i64>, name: &str, address: &str, role: &str) -> PairEnd {
    PairEnd {
        end: end.to_string(),
        network_id,
        name: name.to_string(),
        address: address.to_string(),
        role: role.to_string(),
    }
}

/// A chain's control block; none when none of its controls was read.
fn chain_control(name: &str, c: &EvmControl) -> Option<PairControl> {
    let powers = evm_powers(c);
    (!powers.is_empty()).then(|| PairControl {
        end: "chain".to_string(),
        name: name.to_string(),
        powers,
        extensions: None,
    })
}

/// Whether every control of an EVM token was read.
fn probed(c: &EvmControl) -> bool {
    [&c.owner, &c.pause, &c.blacklist, &c.proxy_admin].iter().all(|p| p.is_some())
}

/// An issuer token's control blocks and tag; `None` until its mint is read. The ends are the mint
/// and the counterpart's token, so without that token not every end was read.
fn issuer_control(facts: &PairFacts, chain: &str) -> Option<(Vec<PairControl>, &'static str)> {
    let mint = facts.mint.as_ref()?;
    let mut control = vec![PairControl {
        end: "solana".to_string(),
        name: "Solana".to_string(),
        powers: mint_powers(mint, None),
        extensions: Some(mint.extensions.clone()),
    }];
    let token = facts.counterpart.as_ref();
    if let Some(t) = token {
        control.extend(chain_control(chain, &t.control));
    }
    let tag = page_tag(&control, token.is_some_and(|t| probed(&t.control)));
    Some((control, tag))
}

/// How old a figure may be and still count: two read intervals.
fn max_age(facts: &PairFacts) -> i64 {
    i64::try_from(facts.interval_secs.saturating_mul(2)).unwrap_or(i64::MAX)
}

fn now() -> i64 {
    chrono::Utc::now().timestamp()
}

/// What Rome holds of an origin token (the held read summed over its forms, as old as the oldest)
/// and the earliest slot a form was read at. `None` unless every form is read and none is a funded
/// reserve (as in the balance check).
async fn rome_figure(
    db: &PgPool,
    chain_id: i64,
    network: i64,
    origin: &str,
) -> Result<Option<(Measured, Option<i64>)>, AppError> {
    let row = sqlx::query(
        "SELECT TRUNC(SUM(h.held_raw))::TEXT AS amount,
                MIN(h.as_of_slot) AS slot,
                MIN(EXTRACT(EPOCH FROM h.read_at))::BIGINT AS as_of,
                COUNT(*)::BIGINT AS forms_n, COUNT(h.rome_token)::BIGINT AS read_n,
                COALESCE(BOOL_OR(f.not_mintable AND f.kind <> 'rome'), false) AS reserve
         FROM rome_via.solgate_token_forms f
         LEFT JOIN rome_via.solgate_held h USING (chain_id, rome_token)
         WHERE f.chain_id = $1 AND f.origin_network = $2 AND f.origin_address = $3",
    )
    .bind(chain_id)
    .bind(network)
    .bind(origin)
    .fetch_one(db)
    .await?;
    let forms: i64 = row.try_get("forms_n")?;
    let read: i64 = row.try_get("read_n")?;
    if forms == 0 || forms != read || row.try_get::<bool, _>("reserve")? {
        return Ok(None);
    }
    let amount: Option<String> = row.try_get("amount")?;
    let as_of: Option<i64> = row.try_get("as_of")?;
    let slot: Option<i64> = row.try_get("slot")?;
    Ok(amount
        .and_then(|a| U256::from_dec_str(&a).ok())
        .zip(as_of)
        .map(|(amount, as_of)| (Measured { amount, as_of }, slot)))
}

/// The block time of the asset's latest transfer on Rome, and whether one landed after `read_slot`.
async fn latest_transfer(
    db: &PgPool,
    chain_id: i64,
    network: i64,
    origin: &str,
    read_slot: Option<i64>,
) -> Result<(Option<i64>, bool), AppError> {
    let row = sqlx::query(
        "SELECT MAX(block_ts) AS ts, COALESCE(MAX(slot_number) > $4, false) AS unread
         FROM rome_via.solgate_transfers
         WHERE chain_id = $1 AND origin_network = $2 AND origin_address = $3",
    )
    .bind(chain_id)
    .bind(network)
    .bind(origin)
    .bind(read_slot)
    .fetch_one(db)
    .await?;
    Ok((row.try_get("ts")?, row.try_get("unread")?))
}

async fn pair_detail(
    db: &PgPool,
    chain_id: i64,
    sg: &SolgateApiConfig,
    verified: &HashSet<String>,
    network: i64,
    origin: &str,
) -> Result<PairDetail, AppError> {
    let rome_net = sg.network_id.unwrap_or(0) as i64;
    if !solana_ready(db, chain_id).await? {
        return Err(unknown());
    }
    let sql = format!(
        "SELECT q.*, d.facts FROM ({LIVE_PAIRS_SQL}) q
         LEFT JOIN rome_via.solgate_pair_detail d
                ON d.chain_id = $1 AND d.kind = 'open'
               AND d.origin_network = q.origin_network AND d.origin_address = q.origin_address
         WHERE q.origin_network = $3 AND q.origin_address = $4
         LIMIT 1"
    );
    let row = sqlx::query(&sql)
        .bind(chain_id)
        .bind(rome_net)
        .bind(network)
        .bind(origin)
        .fetch_optional(db)
        .await?
        .ok_or_else(unknown)?;
    let text = |k: &str| row.try_get::<Option<String>, _>(k).ok().flatten().filter(|v| !v.is_empty());
    let facts = facts_of(row.try_get("facts")?)?;
    let mint_facts = facts.mint.clone().ok_or_else(unknown)?;

    let born = if text("born").as_deref() == Some("evm") { Born::Evm } else { Born::Solana };
    let evm = born == Born::Evm;
    let token = text("token").ok_or_else(unknown)?;
    let mint = text("mint").ok_or_else(unknown)?;
    let symbol = text("symbol").unwrap_or_else(|| short(&token));
    let decimals = facts
        .decimals
        .map(u32::from)
        .or_else(|| row.try_get::<Option<i32>, _>("decimals").ok().flatten().and_then(|d| u32::try_from(d).ok()))
        .ok_or_else(unknown)?;
    let origin_name = if evm { network_name(sg, network) } else { "Rome".to_string() };
    let native = if evm { origin == ZERO_ADDRESS } else { mint == WRAPPED_SOL_MINT };

    let read = rome_figure(db, chain_id, network, origin).await?;
    let rome = read.map(|(figure, _)| figure);
    // Read after Rome's figure, so a transfer stored in between counts as unread.
    let (last_transfer, unread_transfer) =
        latest_transfer(db, chain_id, network, origin, read.and_then(|(_, slot)| slot)).await?;
    let home = facts.home.clone().unwrap_or_default();
    let (total, lock) = if evm {
        (measured(home.total.as_ref()), measured(home.lock.as_ref()))
    } else {
        let total = (!native)
            .then(|| {
                let units = U256::from_dec_str(&mint_facts.supply).ok()?;
                Some(Measured {
                    amount: scale_units(units, u32::from(mint_facts.decimals), decimals)?,
                    as_of: mint_facts.as_of,
                })
            })
            .flatten();
        (total, rome)
    };
    let copies = facts
        .copies
        .iter()
        .map(|(net, c)| CopyInput {
            network_id: i64::from(*net),
            name: network_name(sg, i64::from(*net)),
            state: match (c.gas_coin, measured(c.supply.as_ref())) {
                (true, _) => CopyState::GasCoin,
                (false, Some(m)) => CopyState::Measured(m),
                (false, None) => CopyState::Unread,
            },
        })
        .collect();
    let inputs = SupplyInputs {
        born,
        symbol: symbol.clone(),
        decimals,
        home_name: if evm { origin_name.clone() } else { "Solana".to_string() },
        home_network: evm.then_some(network),
        native,
        total,
        lock,
        rome: if evm { rome } else { None },
        copies,
        last_transfer,
        unread_transfer,
    };

    let mut ends = vec![
        end("solana", None, "Solana", &mint, "mint"),
        end("rome", Some(rome_net), "Rome", &token, "rome_token"),
    ];
    if evm {
        ends.push(end("chain", Some(network), &origin_name, origin, "home"));
    }
    for (net, c) in &facts.copies {
        if let Some(a) = &c.address {
            let net = i64::from(*net);
            ends.push(end("chain", Some(net), &network_name(sg, net), a, "copy"));
        }
    }

    let mut control = vec![PairControl {
        end: "solana".to_string(),
        name: "Solana".to_string(),
        powers: pair_mint_powers(&mint_facts, born, facts.pda.as_deref()),
        extensions: Some(mint_facts.extensions.clone()),
    }];
    if evm && !native {
        control.extend(chain_control(&origin_name, &home.control));
    }

    let caller: Option<String> = if evm {
        sqlx::query_scalar(
            "SELECT value FROM rome_via.solgate_pair_events
             WHERE chain_id = $1 AND kind = 'begun' AND subject = $2 AND network_id = $3 AND address = $4
             ORDER BY slot_number DESC LIMIT 1",
        )
        .bind(chain_id)
        .bind(text("added_by"))
        .bind(network)
        .bind(origin)
        .fetch_optional(db)
        .await?
    } else {
        None
    };
    let listed = [Some(token.clone()), text("adapter")]
        .into_iter()
        .flatten()
        .any(|a| verified.contains(&a.to_ascii_lowercase()));
    let balance = load_balances(db, chain_id)
        .await?
        .get(&(network, origin.to_string()))
        .cloned();

    // The ends with a control of their own: the mint, its holders told apart, and the home token.
    let told = control[0].powers.iter().all(|p| p.holder_kind != "unknown");
    let all_read = told && (!evm || native || probed(&home.control));

    Ok(PairDetail {
        kind: "open".to_string(),
        symbol,
        name: text("name"),
        decimals,
        born: if evm { "evm" } else { "solana" }.to_string(),
        tag: page_tag(&control, all_read).to_string(),
        registry: registry(listed),
        origin: PairOrigin {
            network_id: network,
            name: origin_name,
            address: origin.to_string(),
        },
        ends,
        made_bridgeable: PairMadeBridgeable {
            ts: row.try_get::<Option<i64>, _>("added_ts")?.map(iso_from_unix),
            tx_hash: text("added_tx").unwrap_or_default(),
            path: if evm { "factory" } else { "asset_book" }.to_string(),
            caller,
        },
        control,
        supply: supply(&inputs, now(), max_age(&facts)),
        balance,
        transfers_href: format!("/apps/bridge/transfers?asset={network}:{origin}"),
    })
}

fn registry(listed: bool) -> String {
    if listed { "listed" } else { "not_listed" }.to_string()
}

/// A supply row of an issuer token: a measured figure in origin units.
fn issuer_row(label: String, network_id: Option<i64>, value: Option<Measured>) -> PairSupplyRow {
    PairSupplyRow {
        label,
        network_id,
        amount: value.map(|m| m.amount.to_string()),
        measured: value.is_some(),
        as_of: value.map(|m| iso_from_unix(m.as_of)),
        note: value.is_none().then(|| "not measured".to_string()),
    }
}

/// The block time of the controller's latest bridge message.
async fn latest_message(db: &PgPool, chain_id: i64, controller: &str) -> Result<Option<i64>, AppError> {
    Ok(sqlx::query_scalar(
        "SELECT MAX(block_ts) FROM rome_via.solgate_pair_events
         WHERE chain_id = $1 AND kind = 'message' AND subject = $2",
    )
    .bind(chain_id)
    .bind(controller)
    .fetch_one(db)
    .await?)
}

/// The registry lists a token when its controller is verified, or, born `evm`, an ERC-20 of its mint:
/// the PDA holds that mint's authority. An escrow says nothing, as anyone can open one for a PDA.
fn issuer_listed(verified: &HashSet<String>, born: &str, controller: &str, wrappers: &[String]) -> bool {
    let wrappers = if born == "evm" { wrappers } else { &[] };
    std::iter::once(controller)
        .chain(wrappers.iter().map(String::as_str))
        .any(|a| verified.contains(&a.to_ascii_lowercase()))
}

/// This chain's ERC-20s of each of `mints`.
async fn wrappers_of(
    db: &PgPool,
    chain_id: i64,
    mints: &[String],
) -> Result<HashMap<String, Vec<String>>, AppError> {
    let rows: Vec<(String, String)> = sqlx::query_as(
        "SELECT mint, address::TEXT FROM rome_via.token_metadata WHERE chain_id = $1 AND mint = ANY($2)",
    )
    .bind(chain_id)
    .bind(mints)
    .fetch_all(db)
    .await?;
    let mut out: HashMap<String, Vec<String>> = HashMap::new();
    for (mint, address) in rows {
        out.entry(mint).or_default().push(address);
    }
    Ok(out)
}

/// The stored facts of the issuer row `t`: per mint for a Solana-issuer token.
const ISSUER_FACTS_JOIN: &str = "
    LEFT JOIN rome_via.solgate_pair_detail d
           ON d.chain_id = $1 AND d.kind = 'issuer'
          AND d.origin_network = $2 AND d.origin_address = t.controller
          AND d.mint = CASE WHEN t.born = 'solana' THEN t.mint ELSE '' END";

async fn issuer_detail(
    db: &PgPool,
    chain_id: i64,
    sg: &SolgateApiConfig,
    verified: &HashSet<String>,
    controller: &str,
    wanted: Option<&str>,
) -> Result<PairDetail, AppError> {
    let rome_net = sg.network_id.unwrap_or(0) as i64;
    // With several mints and none asked for: the first one that was read.
    let sql = format!(
        "SELECT t.mint, t.born, t.symbol, t.name, t.counterpart_network, t.counterpart_address,
                t.first_tx, t.first_ts, d.facts
         FROM rome_via.solgate_issuer_tokens t {ISSUER_FACTS_JOIN}
         WHERE t.chain_id = $1 AND t.controller = $3 AND t.mint IS NOT NULL
           AND ($4::TEXT IS NULL OR t.mint = $4)
         ORDER BY d.facts IS NULL, t.mint
         LIMIT 1"
    );
    let row = sqlx::query(&sql)
        .bind(chain_id)
        .bind(rome_net)
        .bind(controller)
        .bind(wanted)
        .fetch_optional(db)
        .await?
        .ok_or_else(unknown)?;
    let facts = facts_of(row.try_get("facts")?)?;
    let mint_facts = facts.mint.clone().ok_or_else(unknown)?;
    let mint: String = row.try_get("mint")?;
    let solana = row.try_get::<String, _>("born")? == "solana";
    let network: i64 = row.try_get("counterpart_network")?;
    let counterpart: String = row.try_get("counterpart_address")?;
    let chain = network_name(sg, network);
    let symbol = row
        .try_get::<Option<String>, _>("symbol")?
        .unwrap_or_else(|| short(&mint));
    let decimals = u32::from(facts.decimals.unwrap_or(mint_facts.decimals));
    let (control, tag) = issuer_control(&facts, &chain).ok_or_else(unknown)?;

    let in_page_units = |amount: U256| scale_units(amount, u32::from(mint_facts.decimals), decimals);
    let minted = U256::from_dec_str(&mint_facts.supply)
        .ok()
        .and_then(in_page_units)
        .map(|amount| Measured {
            amount,
            as_of: mint_facts.as_of,
        });
    let mut ends = vec![
        end("solana", None, "Solana", &mint, "mint"),
        end("rome", Some(rome_net), "Rome", controller, "controller"),
        end("chain", Some(network), &chain, &counterpart, "counterpart"),
    ];
    let token = facts.counterpart.as_ref();
    let token_name = token.map(|t| t.symbol.clone().unwrap_or_else(|| short(&t.address)));
    if let Some(t) = token {
        let role = if solana { "copy" } else { "home" };
        ends.push(end("chain", Some(network), &chain, &t.address, role));
    }
    // No AggLayer lock on either path: the issuer's own contracts hold the tokens.
    let supply = if solana {
        let escrow = measured(facts.escrow.as_ref())
            .and_then(|m| Some(Measured { amount: in_page_units(m.amount)?, ..m }));
        let copy = token.zip(token_name).map(|(t, name)| {
            let value = measured(t.supply.as_ref()).zip(t.decimals).and_then(|(m, d)| {
                let amount = scale_units(m.amount, u32::from(d), decimals)?;
                Some(Measured { amount, ..m })
            });
            let state = value.map_or(CopyState::Unread, CopyState::Measured);
            (name, CopyInput { network_id: network, name: chain.clone(), state })
        });
        let inputs = EscrowInputs {
            decimals,
            total: minted,
            escrow,
            copy,
            // Read after the facts, so a message stored in between counts.
            last_message: latest_message(db, chain_id, controller).await?,
        };
        escrow_supply(&inputs, now(), max_age(&facts))
    } else {
        let mut rows = vec![issuer_row("Solana mint supply".to_string(), None, minted)];
        if let Some((t, name)) = token.zip(token_name) {
            rows.push(issuer_row(
                format!("{name} supply on {chain}"),
                Some(network),
                measured(t.supply.as_ref()),
            ));
        }
        PairSupply {
            rows,
            bucket: None,
            flag: None,
            pool_note: false,
        }
    };

    let born = if solana { "solana" } else { "evm" };
    let wrappers = wrappers_of(db, chain_id, std::slice::from_ref(&mint)).await?;
    let listed = issuer_listed(verified, born, controller, wrappers.get(&mint).map_or(&[], Vec::as_slice));
    let origin = if solana {
        PairOrigin {
            network_id: rome_net,
            name: "Solana".to_string(),
            address: mint.clone(),
        }
    } else {
        PairOrigin {
            network_id: network,
            name: chain,
            address: counterpart,
        }
    };

    Ok(PairDetail {
        kind: "issuer".to_string(),
        symbol,
        name: row.try_get("name")?,
        decimals,
        born: born.to_string(),
        tag: tag.to_string(),
        registry: registry(listed),
        origin,
        ends,
        made_bridgeable: PairMadeBridgeable {
            ts: row.try_get::<Option<i64>, _>("first_ts")?.map(iso_from_unix),
            tx_hash: row.try_get("first_tx")?,
            path: "issuer_messages".to_string(),
            caller: None,
        },
        control,
        supply,
        balance: None,
        transfers_href: format!("/address/{controller}"),
    })
}

/// The issuer-path tokens, newest first (`issuerTokens` of GET /apps/bridge).
pub async fn issuer_tokens(
    db: &PgPool,
    chain_id: i64,
    sg: &SolgateApiConfig,
    verified: &HashSet<String>,
) -> Result<Vec<IssuerToken>, AppError> {
    let rome_net = sg.network_id.unwrap_or(0) as i64;
    let sql = format!(
        "SELECT t.controller, t.mint, t.born, t.symbol, t.counterpart_network, t.counterpart_address,
                t.first_tx, t.first_ts, d.facts
         FROM rome_via.solgate_issuer_tokens t {ISSUER_FACTS_JOIN}
         WHERE t.chain_id = $1 AND t.mint IS NOT NULL
         ORDER BY t.first_slot DESC, t.controller, t.mint"
    );
    let rows = sqlx::query(&sql).bind(chain_id).bind(rome_net).fetch_all(db).await?;
    let mints = rows
        .iter()
        .map(|r| r.try_get("mint"))
        .collect::<Result<Vec<String>, _>>()?;
    let wrappers = wrappers_of(db, chain_id, &mints).await?;
    rows.iter()
        .zip(mints)
        .map(|(r, mint)| {
            let controller: String = r.try_get("controller")?;
            let network_id: i64 = r.try_get("counterpart_network")?;
            let name = network_name(sg, network_id);
            let tag = r
                .try_get::<Option<serde_json::Value>, _>("facts")?
                .and_then(|v| serde_json::from_value::<PairFacts>(v).ok())
                .and_then(|f| issuer_control(&f, &name))
                .map_or("unknown", |(_, tag)| tag);
            let born: String = r.try_get("born")?;
            let listed = issuer_listed(verified, &born, &controller, wrappers.get(&mint).map_or(&[], Vec::as_slice));
            Ok(IssuerToken {
                symbol: r
                    .try_get::<Option<String>, _>("symbol")?
                    .unwrap_or_else(|| short(&mint)),
                counterpart: IssuerCounterpart {
                    network_id,
                    name,
                    address: r.try_get("counterpart_address")?,
                },
                first_seen: IssuerFirstSeen {
                    ts: r.try_get::<Option<i64>, _>("first_ts")?.map(iso_from_unix),
                    tx_hash: r.try_get("first_tx")?,
                },
                registry: registry(listed),
                born,
                tag: tag.to_string(),
                controller,
                mint,
            })
        })
        .collect()
}

/// GET /api/v1/apps/bridge/pairs/{originNetwork}/{originAddress} — one live Solgate pair: its ends,
/// when and how it was made bridgeable, what controls each end, and supply per chain.
#[utoipa::path(
    get,
    path = "/api/v1/apps/bridge/pairs/{originNetwork}/{originAddress}",
    params(
        ("originNetwork" = u32, Path, description = "The origin's AggLayer network id"),
        ("originAddress" = String, Path, description = "The origin token; this chain's ERC-20 for a Solana-born one")
    ),
    responses(
        (status = 200, description = "kind, symbol, name?, decimals, born, tag, registry, origin, ends[], madeBridgeable, control[], supply {rows[], bucket, flag, poolNote}, balance?, transfersHref; amounts are raw integer strings in `decimals`"),
        (status = 404, description = "Unknown pair, or nothing read for it yet", body = crate::error::ProblemJson),
        (status = 500, description = "Internal error", body = crate::error::ProblemJson)
    ),
    tag = "apps"
)]
pub async fn pair(
    State(state): State<AppState>,
    Path((network, origin)): Path<(String, String)>,
) -> Result<impl IntoResponse, AppError> {
    let sg = config(&state)?;
    let network = i64::from(network.parse::<u32>().map_err(|_| unknown())?);
    let origin = address(&origin)?;
    let (db, chain_id, verified) = (state.db.clone(), state.chain_id, state.verified_tokens.clone());
    let key = format!("rome_via:apps_pair:{chain_id}:{network}:{origin}");
    let body = crate::cache::cached_json(&state, &key, BRIDGE_TTL_SECS, move || async move {
        let detail = pair_detail(&db, chain_id, &sg, &verified, network, &origin).await?;
        serde_json::to_value(detail).map_err(|e| AppError::Internal(e.to_string()))
    })
    .await?;
    Ok(Json(body))
}

#[derive(serde::Deserialize)]
pub struct IssuerQuery {
    /// Which mint, for a controller listed with several.
    mint: Option<String>,
}

/// GET /api/v1/apps/bridge/issuer/{controller} — one issuer-path token, in the same shape.
#[utoipa::path(
    get,
    path = "/api/v1/apps/bridge/issuer/{controller}",
    params(
        ("controller" = String, Path, description = "The Rome controller of the token"),
        ("mint" = Option<String>, Query, description = "The mint, for a controller listed with several; without it, the first")
    ),
    responses(
        (status = 200, description = "The same shape as a pair, with kind `issuer`"),
        (status = 404, description = "Unknown token, or nothing read for it yet", body = crate::error::ProblemJson),
        (status = 500, description = "Internal error", body = crate::error::ProblemJson)
    ),
    tag = "apps"
)]
pub async fn issuer(
    State(state): State<AppState>,
    Path(controller): Path<String>,
    Query(query): Query<IssuerQuery>,
) -> Result<impl IntoResponse, AppError> {
    let sg = config(&state)?;
    let controller = address(&controller)?;
    let mint = query.mint;
    // A base58 key; anything else is no mint of ours (and never a cache key).
    if mint.as_ref().is_some_and(|m| m.len() > 44 || !m.bytes().all(|b| b.is_ascii_alphanumeric())) {
        return Err(unknown());
    }
    let (db, chain_id, verified) = (state.db.clone(), state.chain_id, state.verified_tokens.clone());
    let key = format!("rome_via:apps_issuer:{chain_id}:{controller}:{}", mint.as_deref().unwrap_or_default());
    let body = crate::cache::cached_json(&state, &key, BRIDGE_TTL_SECS, move || async move {
        let detail = issuer_detail(&db, chain_id, &sg, &verified, &controller, mint.as_deref()).await?;
        serde_json::to_value(detail).map_err(|e| AppError::Internal(e.to_string()))
    })
    .await?;
    Ok(Json(body))
}
