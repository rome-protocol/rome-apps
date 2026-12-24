use crate::api::admin::{start_rpc_server, HerculesAdmin};
use rome_sdk::rome_evm_client::indexer::config::{
    RollupIndexerConfig, SolanaBlockLoaderConfig, StorageConfig,
};
use rome_sdk::rome_evm_client::indexer::{ProgramResult, StandaloneIndexer};
use solana_sdk::clock::Slot;
#[allow(unused_imports)]
use solana_commitment_config::CommitmentLevel;
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

#[derive(Clone, serde::Serialize, serde::Deserialize, Debug)]
pub enum HerculesMode {
    Indexer,
    Recovery,
}

#[derive(serde::Serialize, serde::Deserialize, Debug)]
pub struct HerculesConfig {
    pub start_slot: u64,
    pub end_slot: Option<u64>,
    pub storage: StorageConfig,
    pub block_loader: Option<SolanaBlockLoaderConfig>,
    pub admin_rpc: SocketAddr,
    pub rollup_indexer: Option<RollupIndexerConfig>,
    pub mode: Option<HerculesMode>,
    pub indexing_interval_ms: Option<u64>,
}

const DEFAULT_INDEXING_INT_MS: u64 = 400;

impl HerculesConfig {
    /// The effective `rollup_indexer.block_parser.index_cpi_rome_calls`: off when
    /// the key is absent or there is no `rollup_indexer` section.
    pub fn index_cpi_rome_calls(&self) -> bool {
        self.rollup_indexer
            .as_ref()
            .is_some_and(|config| config.block_parser.index_cpi_rome_calls)
    }

    /// The effective `block_loader.index_cpi_rome_calls`: off when the key is
    /// absent or there is no `block_loader` section.
    pub fn loader_index_cpi_rome_calls(&self) -> bool {
        self.block_loader
            .as_ref()
            .is_some_and(|config| config.index_cpi_rome_calls)
    }

    /// Settings that depend on each other, checked before anything starts: the parser's
    /// `index_cpi_rome_calls` needs its `per_instruction_tx_result` (the same rule the SDK
    /// applies when it reads the config, here also for a config built another way).
    /// Everything off (the default) always passes.
    pub fn validate(&self) -> anyhow::Result<()> {
        if let Some(rollup_indexer) = self.rollup_indexer.as_ref() {
            if let Err(reason) = rollup_indexer.block_parser.validate() {
                anyhow::bail!("invalid rollup_indexer.block_parser config: {reason}");
            }
        }
        Ok(())
    }

    /// The effective `rollup_indexer.block_parser.per_instruction_tx_result`:
    /// off when the key is absent or there is no `rollup_indexer` section (an
    /// instance that only loads Solana blocks parses nothing).
    pub fn per_instruction_tx_result(&self) -> bool {
        self.rollup_indexer
            .as_ref()
            .is_some_and(|config| config.block_parser.per_instruction_tx_result)
    }

    /// The effective `rollup_indexer.block_parser.solana_v1_sender_bound_id_slot`: the slot N from which a Solana-wallet external-V1 tx is stored under its
    /// sender-bound id. `None` (off) when the key is absent or there is no `rollup_indexer`
    /// section. The key is parsed by the SDK's `BlockParserConfig` and handed to the parser by
    /// its `init`; nothing is added here. N must be the same on every indexer of a chain, and
    /// equal to the proxies' `solana_v1_sender_bound_id_slot`.
    pub fn solana_v1_sender_bound_id_slot(&self) -> Option<Slot> {
        self.rollup_indexer
            .as_ref()
            .and_then(|config| config.block_parser.solana_v1_sender_bound_id_slot)
    }

    pub async fn init(
        self,
        cancellation_token: CancellationToken,
    ) -> anyhow::Result<(
        jsonrpsee::server::ServerHandle,
        Vec<JoinHandle<ProgramResult<()>>>,
    )> {
        self.validate()?;
        tracing::info!(
            "rollup_indexer.block_parser.per_instruction_tx_result={}",
            self.per_instruction_tx_result()
        );
        tracing::info!(
            "rollup_indexer.block_parser.index_cpi_rome_calls={} block_loader.index_cpi_rome_calls={}",
            self.index_cpi_rome_calls(),
            self.loader_index_cpi_rome_calls()
        );
        tracing::info!(
            "rollup_indexer.block_parser.solana_v1_sender_bound_id_slot={:?}",
            self.solana_v1_sender_bound_id_slot()
        );
        let (solana_block_storage, ethereum_block_storage) =
            self.storage.init(self.start_slot).await?;
        let (indexer_started_tx, indexer_started_rx) = tokio::sync::oneshot::channel();

        let solana_block_loader = self
            .block_loader
            .map(|config| config.init(self.start_slot, solana_block_storage.clone()));

        let rollup_indexer = self.rollup_indexer.map(|config| {
            config.init(
                solana_block_storage.clone(),
                ethereum_block_storage.clone(),
                solana_block_loader.as_ref().map(|b| b.program_id),
            )
        });

        let indexer = StandaloneIndexer {
            solana_block_loader,
            rollup_indexer,
        };

        let (progress_tx, progress_rx) = tokio::sync::watch::channel(0 as Slot);

        let server_handle = start_rpc_server(
            Arc::new(HerculesAdmin::new(
                solana_block_storage,
                ethereum_block_storage,
                indexer_started_rx,
                progress_rx,
            )),
            self.admin_rpc,
        )
        .await?;

        let indexer_handles = match self.mode.clone().unwrap_or(HerculesMode::Indexer) {
            HerculesMode::Indexer => indexer.start_indexing(
                Some(self.start_slot),
                Some(indexer_started_tx),
                self.indexing_interval_ms.unwrap_or(DEFAULT_INDEXING_INT_MS),
                Some(progress_tx),
                cancellation_token,
            ),
            HerculesMode::Recovery => {
                indexer.start_recovery(self.start_slot, self.end_slot, cancellation_token)
            }
        };

        Ok((server_handle, indexer_handles))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config_json(block_parser_extra: serde_json::Value) -> serde_json::Value {
        let mut block_parser = serde_json::json!({
            "chain_id": 1001,
            "parse_mode": "single_state",
        });
        for (k, v) in block_parser_extra.as_object().expect("object") {
            block_parser[k] = v.clone();
        }
        serde_json::json!({
            "start_slot": 0,
            "admin_rpc": "127.0.0.1:8000",
            "storage": { "connection": { "database_url": "postgres://u:p@h/db" } },
            "rollup_indexer": {
                "block_parser": block_parser,
                "block_producer": { "type": "single_state" },
            },
        })
    }

    /// `per_instruction_tx_result` is off by default: an existing config without the key
    /// parses to `false` (today's parse); `false` and `true` come through as written.
    #[test]
    fn per_instruction_tx_result_defaults_off_and_parses() {
        let cfg: HerculesConfig =
            serde_json::from_value(config_json(serde_json::json!({}))).expect("config");
        assert!(!cfg.per_instruction_tx_result());
        let cfg: HerculesConfig = serde_json::from_value(config_json(
            serde_json::json!({ "per_instruction_tx_result": false }),
        ))
        .expect("config");
        assert!(!cfg.per_instruction_tx_result());
        let cfg: HerculesConfig = serde_json::from_value(config_json(
            serde_json::json!({ "per_instruction_tx_result": true }),
        ))
        .expect("config");
        assert!(cfg.per_instruction_tx_result());
    }

    /// A loader-only instance (no `rollup_indexer`) has no parser: the setting reads off.
    #[test]
    fn per_instruction_tx_result_is_off_without_a_rollup_indexer() {
        let mut v = config_json(serde_json::json!({}));
        v.as_object_mut().expect("object").remove("rollup_indexer");
        let cfg: HerculesConfig = serde_json::from_value(v).expect("config");
        assert!(!cfg.per_instruction_tx_result());
    }

    /// A config with a `block_loader` section and the given extra keys on each side.
    fn config_json_with_loader(
        block_parser_extra: serde_json::Value,
        block_loader_extra: serde_json::Value,
    ) -> serde_json::Value {
        let mut v = config_json(block_parser_extra);
        let mut block_loader = serde_json::json!({
            "program_id": "CmobH2vR6aUtQ8x4xd1LYNiH6k2G7PFT5StTgWqvy2VU",
            "commitment": "confirmed",
            "client": { "providers": ["http://solana1:8899"] },
        });
        for (k, val) in block_loader_extra.as_object().expect("object") {
            block_loader[k] = val.clone();
        }
        v["block_loader"] = block_loader;
        v
    }

    /// `index_cpi_rome_calls` is off by default on both sides: an existing config
    /// without the keys reads `false` (today's behaviour) and validates; set values come through.
    #[test]
    fn index_cpi_rome_calls_defaults_off_and_parses() {
        let cfg: HerculesConfig = serde_json::from_value(config_json_with_loader(
            serde_json::json!({}),
            serde_json::json!({}),
        ))
        .expect("config");
        assert!(!cfg.index_cpi_rome_calls());
        assert!(!cfg.loader_index_cpi_rome_calls());
        cfg.validate().expect("everything off is valid");

        let cfg: HerculesConfig = serde_json::from_value(config_json_with_loader(
            serde_json::json!({ "per_instruction_tx_result": true, "index_cpi_rome_calls": true }),
            serde_json::json!({ "index_cpi_rome_calls": true }),
        ))
        .expect("config");
        assert!(cfg.index_cpi_rome_calls());
        assert!(cfg.loader_index_cpi_rome_calls());
        cfg.validate()
            .expect("both on with per-instruction is valid");
    }

    /// A loader-only instance (no `rollup_indexer`) has no parser: the parser setting reads off
    /// and validation passes.
    #[test]
    fn index_cpi_rome_calls_is_off_without_a_rollup_indexer() {
        let mut v = config_json_with_loader(serde_json::json!({}), serde_json::json!({}));
        v.as_object_mut().expect("object").remove("rollup_indexer");
        let cfg: HerculesConfig = serde_json::from_value(v).expect("config");
        assert!(!cfg.index_cpi_rome_calls());
        cfg.validate().expect("no parser, nothing to check");
    }

    /// `index_cpi_rome_calls` without `per_instruction_tx_result` is refused: when the config
    /// is read (the SDK's rule) and by `validate` (a config built another way).
    #[test]
    fn index_cpi_rome_calls_without_per_instruction_tx_result_is_refused() {
        for extra in [
            serde_json::json!({ "index_cpi_rome_calls": true }),
            serde_json::json!({ "index_cpi_rome_calls": true, "per_instruction_tx_result": false }),
        ] {
            let err = serde_json::from_value::<HerculesConfig>(config_json(extra))
                .expect_err("must not load")
                .to_string();
            assert!(
                err.contains("requires block_parser.per_instruction_tx_result"),
                "{err}"
            );
        }

        let mut cfg: HerculesConfig = serde_json::from_value(config_json(serde_json::json!({
            "per_instruction_tx_result": true,
            "index_cpi_rome_calls": true,
        })))
        .expect("config");
        cfg.validate().expect("valid with both");
        cfg.rollup_indexer
            .as_mut()
            .expect("rollup_indexer")
            .block_parser
            .per_instruction_tx_result = false;
        let err = cfg.validate().expect_err("must be refused").to_string();
        assert!(err.contains("index_cpi_rome_calls"), "{err}");
        assert!(err.contains("per_instruction_tx_result"), "{err}");
    }

    /// `solana_v1_sender_bound_id_slot` is off by default: an existing config
    /// without the key reads `None` (today's ids); a set slot comes through, also next to the
    /// other parser keys, and a loader-only instance (no `rollup_indexer`) reads off.
    #[test]
    fn solana_v1_sender_bound_id_slot_defaults_off_and_parses() {
        let cfg: HerculesConfig =
            serde_json::from_value(config_json(serde_json::json!({}))).expect("config");
        assert_eq!(cfg.solana_v1_sender_bound_id_slot(), None);
        cfg.validate().expect("off is valid");

        let cfg: HerculesConfig = serde_json::from_value(config_json(
            serde_json::json!({ "solana_v1_sender_bound_id_slot": 520_000_000u64 }),
        ))
        .expect("config");
        assert_eq!(cfg.solana_v1_sender_bound_id_slot(), Some(520_000_000));
        cfg.validate().expect("a slot needs no other setting");

        let cfg: HerculesConfig = serde_json::from_value(config_json(serde_json::json!({
            "per_instruction_tx_result": true,
            "index_cpi_rome_calls": true,
            "solana_v1_sender_bound_id_slot": 7u64,
        })))
        .expect("config");
        assert_eq!(cfg.solana_v1_sender_bound_id_slot(), Some(7));
        assert!(cfg.per_instruction_tx_result() && cfg.index_cpi_rome_calls());

        let mut v = config_json(serde_json::json!({ "solana_v1_sender_bound_id_slot": 7u64 }));
        v.as_object_mut().expect("object").remove("rollup_indexer");
        let cfg: HerculesConfig = serde_json::from_value(v).expect("config");
        assert_eq!(cfg.solana_v1_sender_bound_id_slot(), None);
    }

    /// The key reaches the parser the SDK builds from the config: `BlockParserConfig::init`
    /// (called by the indexer's `init`) copies it into the parser config. The SDK pins the
    /// parser's behaviour at and below the slot; here the config round trip is what is pinned.
    #[test]
    fn solana_v1_sender_bound_id_slot_survives_a_serde_round_trip() {
        let cfg: HerculesConfig = serde_json::from_value(config_json(
            serde_json::json!({ "solana_v1_sender_bound_id_slot": 42u64 }),
        ))
        .expect("config");
        let block_parser = &cfg
            .rollup_indexer
            .as_ref()
            .expect("rollup_indexer")
            .block_parser;
        let json = serde_json::to_value(block_parser).expect("serializes");
        assert_eq!(json["solana_v1_sender_bound_id_slot"], 42);

        let off: HerculesConfig =
            serde_json::from_value(config_json(serde_json::json!({}))).expect("config");
        let block_parser = &off
            .rollup_indexer
            .as_ref()
            .expect("rollup_indexer")
            .block_parser;
        let json = serde_json::to_value(block_parser).expect("serializes");
        assert!(
            json.get("solana_v1_sender_bound_id_slot").is_none(),
            "off stays absent in a serialized config"
        );
    }
}
