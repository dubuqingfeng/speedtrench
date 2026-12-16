//! HTTP block scanning for EVM logs.
//!
//! Polls `eth_blockNumber`, then fetches each newly observed block's matching
//! logs with `eth_getLogs` and decodes them through the same
//! [`crate::evm_logs::LogDecoderRegistry`] used by the WebSocket subscriber.
//! The scanner is intentionally separate from the WebSocket engine so a
//! benchmark can run both transports against the same decoder and filter.

use std::{
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use anyhow::{Context, Result, bail};
use serde::Serialize;
use serde_json::{Value, json};
use tokio::sync::{mpsc, watch};
use tracing::{info, warn};

use crate::evm_logs::{
    LogDecoderRegistry, LogFilterSpec, LogNewTokenEvent, decode_log_event, logs_filter_json,
};

/// Default HTTP JSON-RPC endpoint used for BSC block scanning.
pub const DEFAULT_EVM_SCAN_RPC_URL: &str = "https://bsc-rpc.publicnode.com";

/// RPC call latency summary for one JSON-RPC method.
#[derive(Debug, Clone, Default, Serialize)]
pub struct RpcCallStats {
    pub calls: u64,
    pub avg_ms: Option<f64>,
    pub min_ms: Option<f64>,
    pub max_ms: Option<f64>,
    #[serde(skip)]
    total_ms: f64,
}

impl RpcCallStats {
    fn record(&mut self, elapsed: Duration) {
        let ms = elapsed.as_secs_f64() * 1000.0;
        self.calls += 1;
        self.total_ms += ms;
        self.avg_ms = Some(self.total_ms / self.calls as f64);
        self.min_ms = Some(self.min_ms.map_or(ms, |value| value.min(ms)));
        self.max_ms = Some(self.max_ms.map_or(ms, |value| value.max(ms)));
    }
}

/// Metrics for the block-scanning worker. The benchmark keeps this behind a
/// mutex so it can still read a snapshot if stop latency is slightly delayed.
#[derive(Debug, Clone, Default, Serialize)]
pub struct BlockScanStats {
    pub start_block: u64,
    pub poll_interval_ms: u64,
    pub last_scanned_block: u64,
    pub latest_block: Option<u64>,
    pub polls: u64,
    pub blocks_scanned: u64,
    pub blocks_with_logs: u64,
    pub logs_returned: u64,
    pub events_decoded: u64,
    pub rpc_errors: u64,
    pub block_number: RpcCallStats,
    pub get_logs: RpcCallStats,
}

/// Minimal JSON-RPC client for the EVM block-scanning path.
pub struct EvmRpcClient {
    client: wreq::Client,
    url: String,
    next_id: u64,
}

impl EvmRpcClient {
    pub fn new(rpc_url: &str, proxy_url: Option<&str>) -> Result<Self> {
        let rpc_url = rpc_url.trim();
        if rpc_url.is_empty() {
            bail!("EVM RPC URL is empty");
        }

        let mut headers = http::HeaderMap::new();
        headers.insert(
            http::header::CONTENT_TYPE,
            http::HeaderValue::from_static("application/json"),
        );
        headers.insert(
            http::header::ACCEPT,
            http::HeaderValue::from_static("application/json"),
        );
        headers.insert(
            http::header::USER_AGENT,
            http::HeaderValue::from_static("speedtrench-evm-scan/0.1"),
        );

        let mut builder = wreq::Client::builder()
            .default_headers(headers)
            .connect_timeout(Duration::from_secs(10))
            .timeout(Duration::from_secs(20));
        if let Some(proxy) = proxy_url.map(str::trim).filter(|value| !value.is_empty()) {
            builder =
                builder.proxy(wreq::Proxy::all(proxy).context("invalid EVM RPC HTTP proxy URL")?);
        }
        let client = builder
            .build()
            .context("failed to build EVM RPC HTTP client")?;

        Ok(Self {
            client,
            url: rpc_url.to_owned(),
            next_id: 1,
        })
    }

    async fn call(&mut self, method: &str, params: Value) -> Result<Value> {
        let id = self.next_id;
        self.next_id = self.next_id.wrapping_add(1);
        let payload = json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": method,
            "params": params,
        });

        let response = self
            .client
            .post(&self.url)
            .body(payload.to_string())
            .send()
            .await
            .with_context(|| format!("EVM RPC {method} HTTP request failed"))?;
        let status = response.status();
        let text = response
            .text()
            .await
            .with_context(|| format!("failed to read EVM RPC {method} response body"))?;

        if !status.is_success() {
            bail!(
                "EVM RPC {method} returned HTTP {}: {}",
                status.as_u16(),
                truncate_for_error(&text, 300)
            );
        }

        let root: Value = serde_json::from_str(&text)
            .with_context(|| format!("EVM RPC {method} returned invalid JSON"))?;
        if let Some(error) = root.get("error") {
            bail!("EVM RPC {method} error: {error}");
        }
        root.get("result")
            .cloned()
            .with_context(|| format!("EVM RPC {method} response is missing result"))
    }

    pub async fn block_number(&mut self) -> Result<u64> {
        let result = self.call("eth_blockNumber", json!([])).await?;
        let raw = result
            .as_str()
            .context("eth_blockNumber result is not a string")?;
        parse_hex_u64(raw).context("eth_blockNumber result is not a valid quantity")
    }

    pub async fn get_logs(
        &mut self,
        filter: &LogFilterSpec,
        from_block: u64,
        to_block: u64,
    ) -> Result<Vec<Value>> {
        let mut filter_json = logs_filter_json(filter);
        let object = filter_json
            .as_object_mut()
            .context("EVM log filter is not a JSON object")?;
        object.insert("fromBlock".to_owned(), json!(format!("0x{from_block:x}")));
        object.insert("toBlock".to_owned(), json!(format!("0x{to_block:x}")));

        let result = self.call("eth_getLogs", json!([filter_json])).await?;
        let logs = result
            .as_array()
            .context("eth_getLogs result is not an array")?;
        Ok(logs.clone())
    }
}

/// Poll latest BSC blocks and emit decoded new-token events for each new block.
///
/// `start_block` is the block number observed before the measurement begins;
/// only blocks strictly greater than it are scanned. Logs are fetched one block
/// at a time so the arrival latency reflects the actual scan path, not a bulk
/// historical backfill.
#[allow(clippy::too_many_arguments)]
pub async fn run_evm_block_scan(
    rpc_url: String,
    proxy_url: Option<String>,
    poll_interval: Duration,
    start_block: u64,
    registry: Arc<LogDecoderRegistry>,
    tx: mpsc::UnboundedSender<LogNewTokenEvent>,
    stats: Arc<Mutex<BlockScanStats>>,
    mut shutdown: watch::Receiver<bool>,
) -> Result<()> {
    if registry.is_empty() {
        bail!("no launchpad log decoders configured");
    }
    let filter = registry.subscription_filter()?;
    let mut rpc = EvmRpcClient::new(&rpc_url, proxy_url.as_deref())?;

    {
        let mut snapshot = stats.lock().expect("block scan stats mutex poisoned");
        snapshot.start_block = start_block;
        snapshot.last_scanned_block = start_block;
        snapshot.poll_interval_ms = poll_interval.as_millis().min(u128::from(u64::MAX)) as u64;
    }

    info!(
        rpc_url = %rpc_url,
        via_proxy = proxy_url.is_some(),
        start_block,
        poll_interval_ms = poll_interval.as_millis(),
        "starting EVM block scan (eth_blockNumber -> eth_getLogs per block)"
    );

    let mut last_scanned = start_block;

    loop {
        if *shutdown.borrow() {
            break;
        }

        let poll_started = Instant::now();
        let poll_result = rpc.block_number().await;
        let poll_elapsed = poll_started.elapsed();

        {
            let mut snapshot = stats.lock().expect("block scan stats mutex poisoned");
            snapshot.polls += 1;
            snapshot.block_number.record(poll_elapsed);
            match &poll_result {
                Ok(latest) => snapshot.latest_block = Some(*latest),
                Err(_) => snapshot.rpc_errors += 1,
            }
        }

        match poll_result {
            Ok(latest) => {
                let mut next = last_scanned.saturating_add(1);
                while next <= latest {
                    if *shutdown.borrow() {
                        break;
                    }

                    let logs_started = Instant::now();
                    let logs_result = rpc.get_logs(&filter, next, next).await;
                    let logs_elapsed = logs_started.elapsed();

                    {
                        let mut snapshot = stats.lock().expect("block scan stats mutex poisoned");
                        snapshot.get_logs.record(logs_elapsed);
                    }

                    match logs_result {
                        Ok(logs) => {
                            {
                                let mut snapshot =
                                    stats.lock().expect("block scan stats mutex poisoned");
                                snapshot.blocks_scanned += 1;
                                snapshot.logs_returned += logs.len() as u64;
                                if !logs.is_empty() {
                                    snapshot.blocks_with_logs += 1;
                                }
                                snapshot.last_scanned_block = next;
                            }

                            for log in logs {
                                match decode_log_event(&registry, &log, "scan") {
                                    Ok(Some(event)) => {
                                        {
                                            let mut snapshot = stats
                                                .lock()
                                                .expect("block scan stats mutex poisoned");
                                            snapshot.events_decoded += 1;
                                        }
                                        if tx.send(event).is_err() {
                                            return Ok(());
                                        }
                                    }
                                    Ok(None) => {}
                                    Err(err) => {
                                        warn!(
                                            block = next,
                                            error = %err,
                                            "failed to decode EVM log returned by block scan"
                                        );
                                    }
                                }
                            }

                            last_scanned = next;
                            next = next.saturating_add(1);
                        }
                        Err(err) => {
                            {
                                let mut snapshot =
                                    stats.lock().expect("block scan stats mutex poisoned");
                                snapshot.rpc_errors += 1;
                            }
                            warn!(
                                block = next,
                                error = %format!("{err:#}"),
                                "eth_getLogs failed; retrying from the same block"
                            );
                            break;
                        }
                    }
                }
            }
            Err(err) => {
                warn!(
                    error = %format!("{err:#}"),
                    "eth_blockNumber failed; retrying after poll interval"
                );
            }
        }

        if sleep_or_shutdown(poll_interval, &mut shutdown).await {
            break;
        }
    }

    Ok(())
}

fn parse_hex_u64(raw: &str) -> Result<u64> {
    let trimmed = raw.trim();
    let hex = trimmed
        .strip_prefix("0x")
        .or_else(|| trimmed.strip_prefix("0X"))
        .unwrap_or(trimmed);
    if hex.is_empty() {
        bail!("empty quantity");
    }
    u64::from_str_radix(hex, 16).context("invalid hex quantity")
}

fn truncate_for_error(text: &str, max_chars: usize) -> String {
    text.chars().take(max_chars).collect()
}

async fn sleep_or_shutdown(duration: Duration, shutdown: &mut watch::Receiver<bool>) -> bool {
    if *shutdown.borrow() {
        return true;
    }
    tokio::select! {
        biased;
        _ = shutdown.changed() => true,
        _ = tokio::time::sleep(duration) => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_hex_quantities() {
        assert_eq!(parse_hex_u64("0x0").unwrap(), 0);
        assert_eq!(parse_hex_u64("0x85359b2").unwrap(), 139680178);
        assert!(parse_hex_u64("0x").is_err());
        assert!(parse_hex_u64("not-hex").is_err());
    }

    #[test]
    fn rpc_stats_tracks_min_avg_max() {
        let mut stats = RpcCallStats::default();
        stats.record(Duration::from_millis(10));
        stats.record(Duration::from_millis(30));
        assert_eq!(stats.calls, 2);
        assert_eq!(stats.min_ms, Some(10.0));
        assert_eq!(stats.max_ms, Some(30.0));
        assert_eq!(stats.avg_ms, Some(20.0));
    }
}
