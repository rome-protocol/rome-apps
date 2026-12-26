use {
    jsonrpsee::types::{error::{CALL_EXECUTION_FAILED_CODE, INTERNAL_ERROR_CODE}, ErrorObjectOwned},
    rome_sdk::{
        rome_evm_client::{
            error::RomeEvmError, rome_evm::{error::RomeProgramError, state::aux::revert_msg,},
        },
        rome_solana::{
            failover::{no_answer_from_node, no_answer_text},
            redact::redact_urls_in,
        },
    },
    solana_client::client_error::ClientError,
    std::sync::atomic::{AtomicBool, Ordering},
    thiserror::Error,
};

/// `transport_errors_as_internal`: the whole message of a request that failed because the
/// Solana node gave no answer. The cause goes to the log only.
pub const NODE_FAILED_MESSAGE: &str = "Solana node request failed";

static TRANSPORT_ERRORS_AS_INTERNAL: AtomicBool = AtomicBool::new(false);

/// `transport_errors_as_internal`, set once at start-up. Off (the default): every error
/// is mapped as before.
pub fn set_transport_errors_as_internal(on: bool) {
    TRANSPORT_ERRORS_AS_INTERNAL.store(on, Ordering::Relaxed);
}

/// Whether `transport_errors_as_internal` is on.
pub fn transport_errors_as_internal() -> bool {
    TRANSPORT_ERRORS_AS_INTERNAL.load(Ordering::Relaxed)
}

/// The error a client gets when the Solana node gave no answer.
pub fn node_failed_object() -> ErrorObjectOwned {
    ErrorObjectOwned::owned(INTERNAL_ERROR_CODE, NODE_FAILED_MESSAGE, None::<String>)
}

/// Whether a panic came from a Solana node that gave no answer. The payload is only
/// tested, never kept.
pub fn panicked_on_no_answer(payload: &(dyn std::any::Any + Send)) -> bool {
    payload
        .downcast_ref::<String>()
        .is_some_and(|text| no_answer_text(text))
}

/// Standard "limit exceeded" JSON-RPC code (Infura/Alchemy/geth) for
/// eth_getLogs queries that match too many results or span too many blocks.
/// Client libraries recognize it as the paginate-and-retry signal.
pub const LOGS_LIMIT_EXCEEDED_CODE: i32 = -32005;

/// Marker the storage layer embeds in its get_logs overflow error
/// (`rome-evm-client::pg_storage` "query returned more than N results …").
/// String-matched here because the SDK surfaces it as `RomeEvmError::Custom`.
const GET_LOGS_OVERFLOW_MARKER: &str = "returned more than";

/// JSON-RPC "invalid params".
const INVALID_PARAMS_CODE: i32 = -32602;

/// `true` for the SDK's pre-instruction errors that the caller's own input
/// causes (`opts.preInstructions`): a refused program or tag, a size
/// bound, a missing program, a failed instruction, the CU bound, too many.
/// The upstream read failures (`account read failed`, `account read returned the
/// wrong number of accounts`) are not input errors and keep the generic mapping.
fn is_pre_ix_input_error(msg: &str) -> bool {
    if msg.starts_with("too many pre-instructions") {
        return true;
    }
    msg.strip_prefix("pre-instruction ").is_some_and(|rest| {
        !rest.contains("account read failed") && !rest.contains("account read returned")
    })
}

#[derive(Debug, Error)]
pub enum ApiError {
    #[error("Response failed: {0}")]
    ResponseFailed(ErrorObjectOwned),

    #[error("Rome Program Error {0}")]
    RomeProgramError(RomeProgramError),

    #[error("Rome-EVM SDK error: {0}")]
    RomeEvmError(RomeEvmError),

    #[error("Solana client error: {0}")]
    SolanaClientError(ClientError),
    
    #[error("Custom error: {0}")]
    Custom(String),
}

impl From<ApiError> for ErrorObjectOwned {
    fn from(e: ApiError) -> ErrorObjectOwned {
        to_error_object(e, transport_errors_as_internal())
    }
}

/// The JSON-RPC error a client gets for `e`.
fn to_error_object(e: ApiError, transport_errors_as_internal: bool) -> ErrorObjectOwned {
    if transport_errors_as_internal && e.is_no_answer_from_node() {
        tracing::warn!("{NODE_FAILED_MESSAGE}: {}", redact_urls_in(&e.to_string()));
        return node_failed_object();
    }
    // A mark only `transport_errors_as_internal` reads: off, the error it holds is mapped.
    let e = match e {
        ApiError::RomeEvmError(RomeEvmError::ReadUnanswered(inner)) => {
            ApiError::RomeEvmError(*inner)
        }
        other => other,
    };
    match e {
        ApiError::ResponseFailed(e) => e,
        ApiError::RomeEvmError(RomeEvmError::EmulationRevert(mes, hex)) => {
            ErrorObjectOwned::owned(3, mes, Some(hex))
        }
        ApiError::RomeEvmError(RomeEvmError::EmulationError(err)) => {
            ErrorObjectOwned::owned(3, err, None::<String>)
        }
        ApiError::RomeEvmError(RomeEvmError::RomeProgramError(err)) => {
            let data = revert_msg(err.to_string());
            let hex = format!("0x{}", hex::encode(data));
            ErrorObjectOwned::owned(3, err.to_string(), Some(hex))
        }
        ApiError::SolanaClientError(err) => {
            ErrorObjectOwned::owned(INTERNAL_ERROR_CODE, err.to_string(), None::<String>)
        }
        ApiError::RomeProgramError(err) => {
            let data = revert_msg(err.to_string());
            let hex = format!("0x{}", hex::encode(data));
            ErrorObjectOwned::owned(3, err.to_string(), Some(hex))
        }
        ApiError::RomeEvmError(RomeEvmError::Custom(msg)) if is_pre_ix_input_error(&msg) => {
            ErrorObjectOwned::owned(INVALID_PARAMS_CODE, msg, None::<String>)
        }
        ApiError::RomeEvmError(RomeEvmError::Custom(msg))
            if msg.contains("get_logs") && msg.contains(GET_LOGS_OVERFLOW_MARKER) =>
        {
            ErrorObjectOwned::owned(LOGS_LIMIT_EXCEEDED_CODE, msg, None::<String>)
        }
        // Catch-all: surface the error's Display instead of an empty string.
        // Unmatched typed variants (TooManyAccounts, NoFreeHolders,
        // HeapExhausted, …) otherwise reach tooling as a blank JSON-RPC
        // message, which cast/forge/MetaMask render as nothing.
        other => {
            ErrorObjectOwned::owned(CALL_EXECUTION_FAILED_CODE, other.to_string(), None::<String>)
        }
    }
}

impl From<RomeEvmError> for ApiError {
    fn from(value: RomeEvmError) -> Self {
        Self::RomeEvmError(value)
    }
}

impl From<ClientError> for ApiError {
    fn from(value: ClientError) -> Self {
        Self::SolanaClientError(value)
    }
}

impl From<RomeProgramError> for ApiError {
    fn from(value: RomeProgramError) -> Self {
        Self::RomeProgramError(value)
    }
}

impl ApiError {
    pub fn custom(msg: impl Into<String>) -> Self {
        Self::Custom(msg.into())
    }

    /// A request the proxy itself sees the node not answer. `cause` goes to the log only.
    pub fn node_unanswered(cause: impl Into<String>) -> Self {
        Self::RomeEvmError(RomeEvmError::SolanaTransport(cause.into()))
    }

    /// A failed Solana call whose message is built by the proxy: the error still says
    /// whether the node answered.
    pub fn solana_call(message: String, error: &ClientError) -> Self {
        Self::RomeEvmError(if no_answer_from_node(error) {
            RomeEvmError::SolanaTransport(message)
        } else {
            RomeEvmError::Custom(message)
        })
    }

    /// The Solana node could not be reached or gave no usable answer.
    fn is_no_answer_from_node(&self) -> bool {
        match self {
            Self::RomeEvmError(e) => e.is_no_answer_from_node(),
            Self::SolanaClientError(e) => no_answer_from_node(e),
            Self::RomeProgramError(RomeProgramError::RpcClientError(e)) => no_answer_from_node(e),
            Self::Custom(text) => no_answer_text(text),
            _ => false,
        }
    }
}

pub type Result<T> = std::result::Result<T, ApiError>;

#[cfg(test)]
mod tests {
    //! Pin the JSON-RPC mapping of the storage layer's get_logs overflow
    //! error: callers (web3.py / ethers / viem) recognize -32005 as the
    //! standard "query returned too many results, paginate" signal that
    //! Infura/Alchemy/geth emit — it must NOT surface as a generic
    //! call-execution failure.
    use super::*;

    /// `transport_errors_as_internal`: a node that gave no answer is -32603 with no data,
    /// whichever variant carries it. Off, and for every other error, nothing changes.
    #[test]
    fn a_node_that_gave_no_answer_maps_to_internal_error() {
        use solana_client::client_error::ClientErrorKind;
        let io = || {
            ClientError::from(ClientErrorKind::Io(std::io::Error::new(
                std::io::ErrorKind::ConnectionRefused,
                "refused",
            )))
        };
        let carriers = || {
            let panic_text = format!(
                "task 1 panicked with message \"error to get balance: {:?}\"",
                RomeProgramError::RpcClientError(io())
            );
            vec![
                ApiError::SolanaClientError(io()),
                ApiError::RomeProgramError(RomeProgramError::RpcClientError(io())),
                ApiError::RomeEvmError(RomeEvmError::from(io())),
                ApiError::RomeEvmError(RomeEvmError::from(RomeProgramError::RpcClientError(io()))),
                ApiError::RomeEvmError(RomeEvmError::EmulationError(panic_text.clone())),
                ApiError::RomeEvmError(RomeEvmError::SolanaTransport("send".into())),
                ApiError::solana_call("get_latest_blockhash: x".into(), &io()),
                ApiError::Custom(panic_text),
            ]
        };
        for e in carriers() {
            let shown = e.to_string();
            let obj = to_error_object(e, true);
            assert_eq!(obj.code(), INTERNAL_ERROR_CODE, "{shown}");
            assert_eq!(obj.message(), NODE_FAILED_MESSAGE, "{shown}");
            assert!(obj.data().is_none(), "{shown}");
        }
        // Off: the codes are those of before.
        let off = to_error_object(
            ApiError::RomeEvmError(RomeEvmError::from(RomeProgramError::RpcClientError(io()))),
            false,
        );
        assert_eq!(off.code(), 3);
        assert!(off.data().is_some());

        let answered = ClientError::from(ClientErrorKind::Custom("preflight failure".into()));
        for e in [
            ApiError::RomeEvmError(RomeEvmError::EmulationRevert(
                "execution reverted".into(),
                "0x08c379a0".into(),
            )),
            ApiError::RomeEvmError(RomeEvmError::EmulationError("StepLimitReached".into())),
            ApiError::RomeProgramError(RomeProgramError::InsufficientLamports(
                Default::default(),
                1,
            )),
            ApiError::SolanaClientError(answered),
            ApiError::custom("boom"),
        ] {
            let shown = e.to_string();
            let on = to_error_object(e, true);
            assert_ne!(on.message(), NODE_FAILED_MESSAGE, "{shown}");
        }
    }

    /// The revert a precompile makes of a failed read: -32603 with the setting on; off,
    /// the code, message and data of the revert, as before.
    #[test]
    fn a_revert_after_an_unanswered_read_maps_by_the_setting() {
        let revert =
            || RomeEvmError::EmulationRevert("execution reverted: x".into(), "0x01".into());
        let marked = || ApiError::RomeEvmError(revert().after_reads(true));
        let on = to_error_object(marked(), true);
        assert_eq!(on.code(), INTERNAL_ERROR_CODE);
        assert!(on.data().is_none());
        let off = to_error_object(marked(), false);
        let before = to_error_object(ApiError::RomeEvmError(revert()), false);
        assert_eq!(off.code(), before.code());
        assert_eq!(off.message(), before.message());
        assert_eq!(off.data().map(|d| d.get()), before.data().map(|d| d.get()));
    }

    /// Pre-instruction errors the caller's input causes are -32602; a revert
    /// stays code 3; an upstream read failure keeps the generic code.
    #[test]
    fn pre_instruction_errors_map_to_invalid_params_and_revert_stays_code_3() {
        for msg in [
            "pre-instruction 1: program Foo is not allowed",
            "pre-instruction 0: failed: Custom(1)",
            "too many pre-instructions: 9, maximum is 8",
            // the bounded-read and bound refusals of the SDK's profile-based limits
            "pre-instruction 0: 17 accounts, maximum is 16",
            "pre-instruction 2: 17 distinct data accounts, maximum is 16",
            "pre-instruction 1: account X is longer than 16384 bytes, the maximum for one account",
            "pre-instruction 3: account X would be 20000 bytes, maximum for one account is 16384",
            "pre-instruction 0: pre-instructions use 1400001 CU, maximum is 1400000",
            "pre-instruction accounts: the listed accounts hold 70000 bytes, maximum is 65536",
            // the SDK's refusal texts that name the limit, its value and the setting
            "pre-instruction 0: lists 65 accounts; a pre-instruction may list at most 16 \
             (proxy setting pre_instruction_limits.max_accounts_per_instruction; the transaction's \
             own accounts are not limited by this)",
            "too many pre-instructions: the request has 9; a request may carry at most 8 \
             (proxy setting pre_instruction_limits.max_instructions; ComputeBudget instructions count)",
            "pre-instruction 0: lists 17 distinct data accounts across all pre-instructions; the \
             request may list at most 16 (proxy setting pre_instruction_limits.max_distinct_accounts, \
             or limits.max_distinct_accounts of the profile limited; the transaction's own accounts \
             are not limited by this)",
            "pre-instruction 0: carries 5000 data bytes; a pre-instruction may carry at most 4096 \
             (a fixed proxy limit, not a setting)",
            "pre-instruction 0: account X is longer than 16384 bytes; a listed account may hold at \
             most 16384 bytes (proxy setting pre_instruction_limits.max_account_bytes)",
            "pre-instruction 3: account X would be 20000 bytes after the instruction; one account \
             may hold at most 16384 bytes (proxy setting pre_instruction_limits.max_account_bytes)",
            "pre-instruction 1: pre-instructions use more than 1400000 CU; all pre-instructions \
             together may use at most 1400000 CU (proxy setting pre_instruction_limits.max_cu)",
            "pre-instruction accounts: the listed accounts hold 70000 bytes together; they may hold \
             at most 65536 bytes (proxy setting pre_instruction_limits.max_total_bytes)",
            "pre-instruction accounts: pre-instructions and the deposit need 1412000 CU; a \
             transaction may use at most 1400000 (a fixed Solana limit, not a setting)",
            "pre-instruction 0: added program X has more than 2097152 bytes of code; the code of an \
             added program may be at most 2097152 bytes (a fixed proxy limit, not a setting)",
        ] {
            let obj: ErrorObjectOwned =
                ApiError::RomeEvmError(RomeEvmError::Custom(msg.to_string())).into();
            assert_eq!(obj.code(), INVALID_PARAMS_CODE, "{msg}");
            assert!(obj.message().contains(msg));
        }
        let read: ErrorObjectOwned = ApiError::RomeEvmError(RomeEvmError::Custom(
            "pre-instruction 0: account read failed: upstream".to_string(),
        ))
        .into();
        assert_eq!(read.code(), CALL_EXECUTION_FAILED_CODE);
        for upstream in [
            "pre-instruction accounts: account read failed: upstream",
            "pre-instruction accounts: account read returned the wrong number of accounts",
        ] {
            let obj: ErrorObjectOwned =
                ApiError::RomeEvmError(RomeEvmError::Custom(upstream.to_string())).into();
            assert_eq!(obj.code(), CALL_EXECUTION_FAILED_CODE, "{upstream}");
        }
        let other: ErrorObjectOwned =
            ApiError::RomeEvmError(RomeEvmError::Custom("something else".to_string())).into();
        assert_eq!(other.code(), CALL_EXECUTION_FAILED_CODE);
        let revert: ErrorObjectOwned = ApiError::RomeEvmError(RomeEvmError::EmulationRevert(
            "execution reverted".to_string(),
            "0x08c379a0".to_string(),
        ))
        .into();
        assert_eq!(revert.code(), 3);
    }

    #[test]
    fn get_logs_overflow_maps_to_limit_exceeded_code() {
        let storage_err = RomeEvmError::Custom(
            "get_logs query returned more than 50000 results — narrow the block range or filters"
                .to_string(),
        );
        let obj: ErrorObjectOwned = ApiError::RomeEvmError(storage_err).into();
        assert_eq!(obj.code(), LOGS_LIMIT_EXCEEDED_CODE);
        assert!(obj.message().contains("more than 50000"));
    }

    /// Other Custom storage errors keep today's generic mapping.
    #[test]
    fn unrelated_custom_errors_keep_generic_mapping() {
        let obj: ErrorObjectOwned =
            ApiError::RomeEvmError(RomeEvmError::Custom("boom".into())).into();
        assert_eq!(obj.code(), CALL_EXECUTION_FAILED_CODE);
    }

    /// Unmatched typed variants (e.g. `TooManyAccounts`, the recurring
    /// estimateGas failure for airdrop/multisend txs over the 62-account cap)
    /// must NOT surface as a blank JSON-RPC message — cast/forge/MetaMask show
    /// the user nothing. The catch-all arm must emit the variant's Display.
    #[test]
    fn unmatched_variant_surfaces_nonempty_display_message() {
        let obj: ErrorObjectOwned =
            ApiError::RomeEvmError(RomeEvmError::TooManyAccounts(63)).into();
        assert_eq!(obj.code(), CALL_EXECUTION_FAILED_CODE);
        assert!(
            !obj.message().is_empty(),
            "blank error message is useless to tooling"
        );
        // Surface the SDK error's own Display — assert against it rather than a
        // hardcoded cap so an SDK cap change can't silently stale this test.
        let display = RomeEvmError::TooManyAccounts(63).to_string();
        assert!(
            obj.message().contains(&display),
            "should surface the Display (want {display:?}, got: {:?})",
            obj.message()
        );
    }
}
