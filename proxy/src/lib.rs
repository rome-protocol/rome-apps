mod api;
mod batcher;
mod batching;
mod config;
mod error;
mod filters;
mod guards;
mod historical;
mod metrics;
mod node_panic;
mod proxy;
mod read_pool;
mod redact;
// The library's entry, `ProxyConfig::init`, never drains; only the binary does.
#[allow(dead_code)]
mod shutdown;

pub use config::ProxyConfig;