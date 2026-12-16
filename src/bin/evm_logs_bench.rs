use std::{
    path::PathBuf,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use anyhow::{Context, Result, bail};
use clap::Parser;
use serde_json::json;
use tokio::sync::{mpsc, oneshot, watch};
use tracing::{info, warn};
use tracing_subscriber::EnvFilter;

use speedtrench::{
    JsonlWriter,
    evm_logs::{DEFAULT_EVM_LOGS_WS_URL, LogDecoderRegistry, LogNewTokenEvent, run_evm_logs_ws},
    evm_scan::{BlockScanStats, DEFAULT_EVM_SCAN_RPC_URL, EvmRpcClient, run_evm_block_scan},
    log_decoders::build_log_decoders,
    non_empty_or, optional_non_empty_str,
    proxy::mask_proxy_for_display,
    stats::{LatencyTracker, ObservationMeta, SourceTelemetryEvent, format_summary_markdown},
    wait_for_shutdown_signal,
};

const DEFAULT_LOG_PATH: &str = "logs/evm_logs_bench.jsonl";
const DEFAULT_DURATION: u64 = 300;
const DEFAULT_GRACE: u64 = 5;
const DEFAULT_POLL_INTERVAL_MS: u64 = 100;
const WS_READY_TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Debug, Parser)]
#[command(
    name = "evm_logs_bench",
    about = "Compare EVM eth_subscribe(logs) over WebSocket with HTTP block scanning (eth_blockNumber + eth_getLogs) using the same launchpad log decoders"
)]
struct Cli {
    /// HTTP JSON-RPC endpoint used for eth_blockNumber and eth_getLogs
    #[arg(
        long,
        env = "EVM_SCAN_RPC_URL",
        default_value = DEFAULT_EVM_SCAN_RPC_URL
    )]
    rpc_url: String,

    /// EVM WebSocket JSON-RPC endpoint used for eth_subscribe(logs)
    #[arg(long, env = "EVM_LOGS_WS_URL", default_value = DEFAULT_EVM_LOGS_WS_URL)]
    ws_url: String,

    /// Launchpad decoder id; repeatable or comma-separated (built-in: fourmeme)
    #[arg(long, env = "EVM_LOGS_LAUNCHPADS", default_value = "fourmeme")]
    launchpad: Vec<String>,

    /// Delay between eth_blockNumber polls (milliseconds)
    #[arg(
        long,
        env = "EVM_SCAN_POLL_INTERVAL_MS",
        default_value_t = DEFAULT_POLL_INTERVAL_MS
    )]
    poll_interval_ms: u64,

    /// Measurement duration in seconds after both sources are ready (0 = run until Ctrl+C)
    #[arg(long, default_value_t = DEFAULT_DURATION)]
    duration: u64,

    /// Post-duration grace drain in seconds for late arrivals of already-seen tokens
    #[arg(long, default_value_t = DEFAULT_GRACE)]
    grace: u64,

    /// Optional HTTP CONNECT proxy URL applied to both the RPC and WebSocket paths
    #[arg(long, env = "SPEEDTRENCH_PROXY")]
    proxy: Option<String>,

    /// Path to append raw decoded new-token events from both sources
    #[arg(long, env = "EVM_LOGS_BENCH_LOG_PATH", default_value = DEFAULT_LOG_PATH)]
    log_path: String,

    /// Disable writing raw decoded events to --log-path
    #[arg(long, default_value_t = false)]
    no_log_file: bool,

    /// Optional path to export the JSON summary (includes block_scan metrics)
    #[arg(long)]
    summary_out: Option<PathBuf>,
}

impl Cli {
    fn effective_rpc_url(&self) -> String {
        non_empty_or(&self.rpc_url, DEFAULT_EVM_SCAN_RPC_URL).to_owned()
    }

    fn effective_ws_url(&self) -> String {
        non_empty_or(&self.ws_url, DEFAULT_EVM_LOGS_WS_URL).to_owned()
    }

    fn effective_proxy(&self) -> Option<String> {
        optional_non_empty_str(self.proxy.as_deref()).map(str::to_owned)
    }

    fn effective_log_path(&self) -> PathBuf {
        PathBuf::from(non_empty_or(&self.log_path, DEFAULT_LOG_PATH))
    }

    fn effective_launchpads(&self) -> Vec<String> {
        let values: Vec<String> = self
            .launchpad
            .iter()
            .map(|value| value.trim())
            .filter(|value| !value.is_empty())
            .map(str::to_owned)
            .collect();
        if values.is_empty() {
            vec!["fourmeme".to_owned()]
        } else {
            values
        }
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let _ = dotenvy::dotenv();

    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .with_writer(std::io::stderr)
        .init();

    let cli = Cli::parse();
    if cli.poll_interval_ms == 0 {
        bail!("--poll-interval-ms must be greater than 0");
    }

    let rpc_url = cli.effective_rpc_url();
    let ws_url = cli.effective_ws_url();
    let proxy = cli.effective_proxy();
    let launchpads = cli.effective_launchpads();
    let log_path = cli.effective_log_path();
    let poll_interval = Duration::from_millis(cli.poll_interval_ms);

    let decoders = build_log_decoders(&launchpads)?;
    let mut launchpad_ids = Vec::new();
    for decoder in &decoders {
        let id = decoder.id().to_owned();
        if !launchpad_ids.contains(&id) {
            launchpad_ids.push(id);
        }
    }
    let registry = Arc::new(LogDecoderRegistry::new(decoders));
    let _ = registry
        .subscription_filter()
        .context("failed to build the EVM logs filter")?;

    let mut sources = Vec::new();
    for id in &launchpad_ids {
        sources.push(format!("{id}:logs"));
        sources.push(format!("{id}:scan"));
    }
    if sources.is_empty() {
        bail!("no launchpad sources configured");
    }

    let mut event_writer = if cli.no_log_file {
        None
    } else {
        Some(JsonlWriter::open_append(&log_path)?)
    };

    let (event_tx, mut event_rx) = mpsc::unbounded_channel::<LogNewTokenEvent>();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let (ready_tx, ready_rx) = oneshot::channel::<()>();

    let mut ws_handle = tokio::spawn(run_evm_logs_ws(
        ws_url.clone(),
        proxy.clone(),
        registry.clone(),
        event_tx.clone(),
        Some(ready_tx),
        shutdown_rx.clone(),
    ));

    info!("waiting for EVM logs WebSocket subscription to be accepted...");
    match tokio::time::timeout(WS_READY_TIMEOUT, ready_rx).await {
        Ok(Ok(())) => {}
        Ok(Err(_)) => {
            let _ = shutdown_tx.send(true);
            ws_handle.abort();
            bail!("EVM logs WebSocket worker exited before subscribing");
        }
        Err(_) => {
            let _ = shutdown_tx.send(true);
            ws_handle.abort();
            bail!(
                "EVM logs WebSocket subscription was not accepted within {}s",
                WS_READY_TIMEOUT.as_secs()
            );
        }
    }

    info!("EVM logs WebSocket subscription accepted; fetching block-scan baseline...");
    let mut setup_rpc = EvmRpcClient::new(&rpc_url, proxy.as_deref())?;
    let start_block = setup_rpc
        .block_number()
        .await
        .context("failed to fetch the baseline block number from --rpc-url")?;
    drop(setup_rpc);
    info!(start_block, "measurement baseline block captured");

    let scan_stats = Arc::new(Mutex::new(BlockScanStats::default()));
    let mut scan_handle = tokio::spawn(run_evm_block_scan(
        rpc_url.clone(),
        proxy.clone(),
        poll_interval,
        start_block,
        registry.clone(),
        event_tx,
        scan_stats.clone(),
        shutdown_rx,
    ));

    let log_sources: Vec<String> = launchpad_ids
        .iter()
        .map(|id| format!("{id}:logs"))
        .collect();
    let scan_sources: Vec<String> = launchpad_ids
        .iter()
        .map(|id| format!("{id}:scan"))
        .collect();

    let mut tracker = LatencyTracker::new(sources.clone());
    for source in &log_sources {
        tracker.set_source_transport(source, "evm-ws");
        tracker.apply_telemetry(SourceTelemetryEvent::Status {
            source: source.clone(),
            transport: "evm-ws".to_owned(),
            status: "connected".to_owned(),
        });
    }
    for source in &scan_sources {
        tracker.set_source_transport(source, "evm-http-blockscan");
        tracker.apply_telemetry(SourceTelemetryEvent::Status {
            source: source.clone(),
            transport: "evm-http-blockscan".to_owned(),
            status: "scanning".to_owned(),
        });
    }
    tracker.set_proxy_display(proxy.as_deref().map(mask_proxy_for_display));

    let mut allow_new_tokens = true;
    let mut in_grace = false;
    let mut phase_deadline = if cli.duration > 0 {
        Some(tokio::time::Instant::now() + Duration::from_secs(cli.duration))
    } else {
        None
    };

    let shutdown_sig = wait_for_shutdown_signal();
    tokio::pin!(shutdown_sig);

    loop {
        let timer_fut = async {
            match phase_deadline {
                Some(deadline) => tokio::time::sleep_until(deadline).await,
                None => std::future::pending::<()>().await,
            }
        };

        tokio::select! {
            biased;
            _ = &mut shutdown_sig => {
                info!("received shutdown signal; finalizing benchmark...");
                let _ = shutdown_tx.send(true);
                break;
            }
            _ = timer_fut => {
                if !in_grace && cli.grace > 0 {
                    in_grace = true;
                    allow_new_tokens = false;
                    info!(
                        grace_secs = cli.grace,
                        unique_tokens = tracker.unique_mints(),
                        "measurement window ended; draining late arrivals for already-seen tokens"
                    );
                    phase_deadline = Some(
                        tokio::time::Instant::now() + Duration::from_secs(cli.grace)
                    );
                } else {
                    info!("benchmark window complete; finalizing...");
                    let _ = shutdown_tx.send(true);
                    break;
                }
            }
            maybe_event = event_rx.recv() => {
                match maybe_event {
                    Some(event) => process_event(
                        event,
                        start_block,
                        allow_new_tokens,
                        &mut tracker,
                        event_writer.as_mut(),
                    ),
                    None => {
                        warn!("event channel closed; finalizing benchmark...");
                        let _ = shutdown_tx.send(true);
                        break;
                    }
                }
            }
        }
    }

    while let Ok(event) = event_rx.try_recv() {
        process_event(
            event,
            start_block,
            false,
            &mut tracker,
            event_writer.as_mut(),
        );
    }

    if tokio::time::timeout(Duration::from_secs(2), &mut ws_handle)
        .await
        .is_err()
    {
        ws_handle.abort();
        warn!("EVM logs WebSocket worker did not stop within 2s; aborted");
    }
    if tokio::time::timeout(Duration::from_secs(2), &mut scan_handle)
        .await
        .is_err()
    {
        scan_handle.abort();
        warn!("block scan worker did not stop within 2s; aborted");
    }

    while let Ok(event) = event_rx.try_recv() {
        process_event(
            event,
            start_block,
            false,
            &mut tracker,
            event_writer.as_mut(),
        );
    }

    let scan_snapshot = scan_stats
        .lock()
        .expect("block scan stats mutex poisoned")
        .clone();
    let summary = tracker.summarize();

    print!("{}", format_summary_markdown(&summary));
    print_scan_stats(&scan_snapshot);

    if let Some(path) = cli.summary_out.as_deref() {
        let mut value = serde_json::to_value(&summary)
            .context("failed to serialize benchmark summary to JSON")?;
        value["block_scan"] = serde_json::to_value(&scan_snapshot)
            .context("failed to serialize block scan metrics")?;
        value["config"] = json!({
            "rpc_url": rpc_url,
            "ws_url": ws_url,
            "launchpads": launchpad_ids,
            "poll_interval_ms": cli.poll_interval_ms,
            "duration_secs": cli.duration,
            "grace_secs": cli.grace,
            "start_block": start_block,
        });

        if let Some(parent) = path.parent()
            && !parent.as_os_str().is_empty()
        {
            std::fs::create_dir_all(parent)
                .with_context(|| format!("failed to create directory {}", parent.display()))?;
        }
        std::fs::write(
            path,
            serde_json::to_string_pretty(&value)
                .context("failed to serialize benchmark summary")?,
        )
        .with_context(|| format!("failed to write JSON summary to {}", path.display()))?;
        info!(path = %path.display(), "wrote JSON summary");
    }

    Ok(())
}

fn process_event(
    event: LogNewTokenEvent,
    start_block: u64,
    allow_new_tokens: bool,
    tracker: &mut LatencyTracker,
    mut event_writer: Option<&mut JsonlWriter>,
) {
    if event.block_number <= start_block {
        return;
    }

    if let Some(writer) = event_writer.as_deref_mut() {
        if let Ok(line) = serde_json::to_string(&event)
            && let Err(err) = writer.write_line(&line)
        {
            warn!(error = %err, "failed to append EVM new_tokens benchmark event");
        }
    }

    let key = event
        .info
        .token
        .clone()
        .unwrap_or_else(|| format!("{}:{}", event.transaction_hash, event.log_index));
    let meta = ObservationMeta {
        slot: Some(event.block_number),
        signature: Some(event.transaction_hash.clone()),
        instruction: Some("TokenCreate".to_owned()),
        name: event.info.name.clone(),
        symbol: event.info.symbol.clone(),
        okx_create_time_ms: None,
    };
    let observed_instant = event.observed_instant.unwrap_or_else(Instant::now);
    let source = event.source.clone();
    let received_at_ms = event.received_at_ms;
    let received_at = event.received_at.clone();

    tracker.apply_telemetry(SourceTelemetryEvent::RawEvent {
        source: source.clone(),
    });

    if let Some(outcome) = tracker.record(
        &source,
        &key,
        observed_instant,
        received_at_ms,
        received_at,
        meta,
        allow_new_tokens,
    ) {
        if outcome.is_first_overall {
            info!(
                source = %source,
                token = %key,
                name = ?event.info.name,
                symbol = ?event.info.symbol,
                block = event.block_number,
                "first seen token"
            );
        } else {
            let deltas: Vec<String> = outcome
                .deltas_vs_existing
                .iter()
                .map(|delta| format!("{:+.1} ms vs {}", delta.delta_ms, delta.earlier_source))
                .collect();
            info!(
                source = %source,
                token = %key,
                block = event.block_number,
                deltas = %deltas.join(", "),
                "matched token arrival"
            );
        }
    }
}

fn print_scan_stats(stats: &BlockScanStats) {
    println!("\n### Block Scan Path Stats");
    println!("| Metric | Value |");
    println!("| --- | ---: |");
    println!("| start_block | {} |", stats.start_block);
    println!("| last_scanned_block | {} |", stats.last_scanned_block);
    println!(
        "| latest_block | {} |",
        stats
            .latest_block
            .map(|value| value.to_string())
            .unwrap_or_else(|| "—".to_owned())
    );
    println!("| polls | {} |", stats.polls);
    println!("| blocks_scanned | {} |", stats.blocks_scanned);
    println!("| blocks_with_logs | {} |", stats.blocks_with_logs);
    println!("| logs_returned | {} |", stats.logs_returned);
    println!("| events_decoded | {} |", stats.events_decoded);
    println!("| rpc_errors | {} |", stats.rpc_errors);
    println!("| get_logs_calls | {} |", stats.get_logs.calls);
    println!(
        "| eth_blockNumber avg (ms) | {} |",
        optional_ms_text(stats.block_number.avg_ms)
    );
    println!(
        "| eth_getLogs avg (ms) | {} |",
        optional_ms_text(stats.get_logs.avg_ms)
    );
}

fn optional_ms_text(value: Option<f64>) -> String {
    value
        .map(|value| format!("{value:.1}"))
        .unwrap_or_else(|| "—".to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cli_handles_empty_optional_and_defaulted_values_cleanly() {
        let cli = Cli::try_parse_from([
            "evm_logs_bench",
            "--rpc-url",
            "",
            "--ws-url",
            "",
            "--proxy",
            "",
            "--launchpad",
            "",
            "--log-path",
            "",
        ])
        .expect("empty CLI/env strings should not fail clap parsing");

        assert_eq!(cli.effective_rpc_url(), DEFAULT_EVM_SCAN_RPC_URL);
        assert_eq!(cli.effective_ws_url(), DEFAULT_EVM_LOGS_WS_URL);
        assert_eq!(cli.effective_proxy(), None);
        assert_eq!(cli.effective_launchpads(), vec!["fourmeme"]);
        assert_eq!(cli.effective_log_path(), PathBuf::from(DEFAULT_LOG_PATH));
    }
}
