//! Selector→signature seed for contracts newer than the harvest in
//! `method_seed_generated.rs`: DEX router, bridge, price book and token contracts.
//! Every row is declared in a public Rome contract repository:
//! rome-aave-v3, rome-agglayer-integration, rome-dex, rome-solidity.
//! Holds ONLY selectors that are in neither `SEED_SIGNATURES` nor
//! `GENERATED_SIGNATURES`. `method_decoder.rs` seeds it only when the
//! `extended_method_seed` feature switch is on, and drops any selector the
//! older tables already carry, so on a collision the existing entry wins.
//! `scripts/harvest_abi_selectors.py --extended` writes a table of this kind from
//! compiled artifacts (`--artifact-dir` names the repositories); it does not
//! reproduce this list row for row.
//! Sorted by selector for stable diffs. 48 distinct selectors.
pub(crate) const EXTENDED_SIGNATURES: &[(&str, &str)] = &[
    ("0x054f7d9c", "frozen()"),
    ("0x05a8da72", "book()"),
    ("0x0d3eafd6", "registrationCount()"),
    ("0x1456926b", "registrationOf(bytes32)"),
    ("0x14f734c2", "self_pda()"),
    ("0x1ea7b42f", "escrow_ata()"),
    ("0x248a9ca3", "getRoleAdmin(bytes32)"),
    ("0x24a9d853", "feeBps()"),
    ("0x259681be", "sourceAccount()"),
    ("0x2d88af4a", "setPauser(address)"),
    ("0x2f2ff15d", "grantRole(bytes32,address)"),
    ("0x30244243", "bridgeOutToSolanaWithHookAccounts(bytes32,uint256,(bytes32,bool,bool)[])"),
    ("0x36568abe", "renounceRole(bytes32,address)"),
    ("0x39c79e0c", "close(bytes32)"),
    ("0x46904840", "feeRecipient()"),
    ("0x480f6d41", "initialize(address,bytes32,string,uint256)"),
    ("0x521af9e2", "hook_program()"),
    ("0x5de3e601", "transferWithHookAccounts(address,uint256,(bytes32,bool,bool)[])"),
    ("0x5e348ee3", "swap(bytes32,bool,uint64,uint64,uint128,bytes32[])"),
    ("0x62a5af3b", "freeze()"),
    ("0x746b59ee", "wormholeMessageRentLamports()"),
    ("0x79ba5097", "acceptOwnership()"),
    ("0x7a4e5393", "accountOfAdapter(address)"),
    ("0x7d023b9d", "cctpMessageRentLamports()"),
    ("0x80be70a3", "transferFromWithHookAccounts(address,address,uint256,(bytes32,bool,bool)[])"),
    ("0x82fb8643", "entryOf(bytes32)"),
    ("0x8723889e", "setMessageRents(uint64,uint64)"),
    ("0x894a8020", "registerPool(bytes32,bytes32[5])"),
    ("0x9015d371", "isEnabled(address)"),
    ("0x91d14854", "hasRole(bytes32,address)"),
    ("0x92a9278b", "hooked_wrapper_deployer()"),
    ("0x93edac9d", "validation_account()"),
    ("0x9fd0506d", "pauser()"),
    ("0xa217fddf", "DEFAULT_ADMIN_ROLE()"),
    ("0xa3f265c6", "unregisterPool(bytes32)"),
    ("0xa4eed2ad", "registerFeed(bytes32,bytes32,uint256,string,uint256)"),
    ("0xa59ead81", "fee_capable()"),
    ("0xa5dadec7", "CLMM_PROGRAM()"),
    ("0xb24976dc", "adapterOf(bytes32)"),
    ("0xb5217bb4", "pools(bytes32)"),
    ("0xb6f10af6", "ensureBridgeAta(bytes32)"),
    ("0xba579733", "registrationAt(uint256)"),
    ("0xbd8ec8c8", "wrapper_kind_by_mint(bytes32)"),
    ("0xc9e99238", "adapterImplementation()"),
    ("0xd547741f", "revokeRole(bytes32,address)"),
    ("0xdf9e0d2a", "DEFAULT_MAX_CONF_BPS()"),
    ("0xe30c3978", "pendingOwner()"),
    ("0xe74b981b", "setFeeRecipient(address)"),
];
