use anyhow::{Context, Result, anyhow, bail};
use chrono::{Datelike, Duration, NaiveDate, Utc, Weekday};
use chrono_tz::America::New_York;
use clap::Parser;
use rithmic_rs::{
    ConnectStrategy,
    api::rithmic_command_types::{
        RithmicBracketOrder, RithmicCancelOrder, RithmicModifyOrder, RithmicOrder,
    },
    config::{RithmicConfig, RithmicEnv},
    plants::{order_plant::RithmicOrderPlant, pnl_plant::RithmicPnlPlant},
    rti::messages::RithmicMessage,
    ws::RithmicStream,
};
use rusqlite::{Connection, OptionalExtension, params};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::{
    collections::{HashMap, HashSet},
    env,
    fs::File,
    io::{BufRead, BufReader, Seek, SeekFrom},
    net::SocketAddr,
    path::{Path, PathBuf},
    str::FromStr,
    sync::{Arc, Mutex},
    thread,
    time::Duration as StdDuration,
};
use tokio::{
    io::{AsyncBufReadExt, BufReader as TokioBufReader},
    net::{TcpListener, TcpStream},
    sync::{Mutex as TokioMutex, Notify, mpsc},
    time::{Duration as TokioDuration, sleep},
};
use tracing::{error, info, warn};
use uuid::Uuid;

const MONTH_CODES: &[char] = &['F', 'G', 'H', 'J', 'K', 'M', 'N', 'Q', 'U', 'V', 'X', 'Z'];
const QUARTERLY_MONTHS: [u32; 4] = [3, 6, 9, 12];

#[derive(Parser, Debug)]
struct Args {
    /// Path to config file
    #[arg(long, default_value = "config.toml")]
    config: String,
    /// Check connection + account discovery then exit
    #[arg(long)]
    check: bool,
    /// Show recent fills from local history
    #[arg(long)]
    history: bool,
    /// Sync order history from Rithmic for today
    #[arg(long)]
    sync: bool,
}

#[derive(Debug, Deserialize, Clone)]
struct ConfigFile {
    app: Option<AppConfig>,
    input: InputConfig,
    accounts: AccountsConfig,
    rithmic: RithmicConfigFile,
    spool: Option<SpoolConfig>,
}

#[derive(Debug, Deserialize, Clone, Default)]
struct AppConfig {
    #[serde(default = "default_true")]
    convert_symbols: bool,
    #[serde(default)]
    dry_run: bool,
    #[serde(default)]
    max_qty: Option<i32>,
    #[serde(default)]
    max_order_age_secs: Option<u64>,
    #[serde(default)]
    symbol_map: HashMap<String, String>,
}

#[derive(Debug, Deserialize, Clone)]
struct InputConfig {
    mode: String,
    path: Option<String>,
    #[serde(default)]
    tcp_listen: Option<String>,
    #[serde(default)]
    stdin: bool,
}

#[derive(Debug, Deserialize, Clone)]
struct AccountsConfig {
    ids: Vec<String>,
    #[serde(default)]
    exclude: Vec<String>,
}

#[derive(Debug, Deserialize, Clone)]
struct RithmicConfigFile {
    env: String,
    #[serde(default)]
    system: Option<String>,
    #[serde(default)]
    user: Option<String>,
    #[serde(default)]
    password: Option<String>,
    #[serde(default)]
    fcm_id: Option<String>,
    #[serde(default)]
    ib_id: Option<String>,
    #[serde(default)]
    url: Option<String>,
    #[serde(default)]
    alt_url: Option<String>,
    #[serde(default)]
    account_id: Option<String>,
    #[serde(default)]
    credentials_file: Option<String>,
}

#[derive(Debug, Deserialize, Clone, Default)]
struct SpoolConfig {
    #[serde(default = "default_spool_path")]
    db_path: String,
    #[serde(default = "default_max_attempts")]
    max_attempts: u32,
    #[serde(default = "default_retry_base")]
    retry_base_secs: u64,
    #[serde(default = "default_retry_max")]
    retry_max_secs: u64,
}

#[derive(Debug, Deserialize, Clone)]
struct InboundOrder {
    #[serde(default)]
    action: Option<String>,
    symbol: Option<String>,
    exchange: Option<String>,
    side: Option<String>,
    qty: Option<i32>,
    #[serde(default)]
    order_type: Option<String>,
    #[serde(default)]
    price: Option<f64>,
    #[serde(default)]
    stop_price: Option<f64>,
    #[serde(default)]
    tif: Option<String>,
    #[serde(default)]
    profit_ticks: Option<i32>,
    #[serde(default)]
    stop_ticks: Option<i32>,
    #[serde(default)]
    account_ids: Option<Vec<String>>,
    #[serde(default)]
    client_id: Option<String>,
    #[serde(default)]
    order_id: Option<String>,
    #[serde(default)]
    timestamp: Option<i64>,
}

#[derive(Clone)]
struct AppContext {
    accounts: Arc<Vec<String>>,
    account_index: Arc<HashMap<String, usize>>,
    convert_symbols: bool,
    dry_run: bool,
    max_qty: Option<i32>,
    max_order_age_secs: Option<u64>,
    symbol_map: Arc<HashMap<String, String>>,
}

struct Spool {
    conn: Arc<Mutex<Connection>>,
}

struct QueueItem {
    id: i64,
    payload: String,
    attempts: u32,
}

#[tokio::main]
async fn main() -> Result<()> {
    dotenvy::dotenv().ok();
    tracing_subscriber::fmt()
        .with_max_level(tracing::Level::INFO)
        .init();

    let args = Args::parse();
    let cfg = load_config(&args.config)?;

    let spool_cfg = cfg.spool.clone().unwrap_or_default();
    let spool = Spool::open(&spool_cfg.db_path)?;

    let accounts = build_accounts(&cfg.accounts)?;
    let mut account_index = HashMap::new();
    for (idx, account_id) in accounts.iter().enumerate() {
        account_index.insert(account_id.to_ascii_lowercase(), idx);
    }
    let symbol_map: HashMap<String, String> = cfg
        .app
        .as_ref()
        .map(|c| {
            c.symbol_map
                .iter()
                .map(|(k, v)| (k.to_ascii_uppercase(), v.clone()))
                .collect()
        })
        .unwrap_or_default();
    if !symbol_map.is_empty() {
        info!("symbol mapping: {:?}", symbol_map);
    }
    let ctx = AppContext {
        accounts: Arc::new(accounts),
        account_index: Arc::new(account_index),
        convert_symbols: cfg.app.as_ref().map(|c| c.convert_symbols).unwrap_or(true),
        dry_run: cfg.app.as_ref().map(|c| c.dry_run).unwrap_or(false),
        max_qty: cfg.app.as_ref().and_then(|c| c.max_qty),
        max_order_age_secs: cfg.app.as_ref().and_then(|c| c.max_order_age_secs),
        symbol_map: Arc::new(symbol_map),
    };

    let rithmic_cfg = build_rithmic_config(&cfg.rithmic)?;
    let session = RithmicSession::new(rithmic_cfg, Some(spool.clone()));

    let notify = Arc::new(Notify::new());

    if args.check {
        session.ensure_connected().await?;
        let handle = session.handle().await?;
        let responses = handle
            .get_account_list()
            .await
            .map_err(|e| anyhow!(e))
            .context("get account list")?;
        let mut seen = Vec::new();
        for response in responses {
            if let RithmicMessage::ResponseAccountList(list) = response.message {
                if let Some(account_id) = list.account_id {
                    seen.push(account_id);
                }
            }
        }
        info!("check ok; broker accounts: {}", seen.join(", "));
        return Ok(());
    }

    if args.history {
        let fills = spool.get_fills(100)?;
        if fills.is_empty() {
            println!("No fills in local history");
        } else {
            println!(
                "{:<20} {:<8} {:<5} {:>4} {:>10} {:<12} {:<10}",
                "Account", "Symbol", "Side", "Qty", "Price", "ExchID", "Status"
            );
            println!("{}", "-".repeat(80));
            for f in fills {
                let ts = chrono::DateTime::from_timestamp(f.filled_at, 0)
                    .map(|dt| dt.format("%H:%M:%S").to_string())
                    .unwrap_or_default();
                println!(
                    "{:<20} {:<8} {:<5} {:>4} {:>10.2} {:<12} {:<10} {}",
                    f.account_id,
                    f.symbol,
                    f.side.as_deref().unwrap_or("?"),
                    f.qty,
                    f.price,
                    f.exchange_order_id.as_deref().unwrap_or("?"),
                    f.status.as_deref().unwrap_or("?"),
                    ts
                );
            }
        }
        return Ok(());
    }

    if args.sync {
        info!("syncing orders from Rithmic...");
        session.ensure_connected().await?;
        let handle = session.handle().await?;

        let mut fill_count = 0;
        for account_id in ctx.accounts.iter() {
            info!("fetching orders for {}...", account_id);
            match handle.show_orders_for_account(account_id).await {
                Ok(resp) => {
                    info!(
                        "  response: rp_code={:?}",
                        match &resp.message {
                            RithmicMessage::ResponseShowOrders(r) => r.rp_code.clone(),
                            _ => vec!["?".to_string()],
                        }
                    );
                }
                Err(e) => warn!("failed for {}: {}", account_id, e),
            }
        }

        // Also subscribe and request history to get notifications
        for account_id in ctx.accounts.iter() {
            let _ = handle.subscribe_order_updates(Some(account_id)).await;
        }

        let today = et_date().format("%Y%m%d").to_string();
        info!("requesting history for {}...", today);
        for account_id in ctx.accounts.iter() {
            let _ = handle
                .show_order_history_summary_for_account(&today, account_id)
                .await;
        }

        // Brief pause to receive any subscription messages
        sleep(TokioDuration::from_secs(2)).await;
        info!("sync complete: {} fills stored", fill_count);
        return Ok(());
    }

    let (line_tx, mut line_rx) = mpsc::unbounded_channel::<String>();

    if cfg.input.stdin {
        let tx = line_tx.clone();
        tokio::spawn(async move {
            if let Err(err) = read_stdin(tx).await {
                error!("stdin reader stopped: {err}");
            }
        });
    }

    if let Some(listen) = cfg.input.tcp_listen.clone() {
        let tx = line_tx.clone();
        tokio::spawn(async move {
            if let Err(err) = listen_tcp(&listen, tx).await {
                error!("tcp listener stopped: {err}");
            }
        });
    }

    if cfg.input.mode == "tail" {
        let Some(path) = cfg.input.path.clone() else {
            bail!("input.mode=tail requires input.path");
        };
        let spool_clone = spool.clone();
        let tx = line_tx.clone();
        thread::spawn(move || {
            if let Err(err) = tail_file_loop(&path, spool_clone, tx) {
                error!("tail loop stopped: {err}");
            }
        });
    } else {
        warn!("input.mode is not tail; only stdin/tcp will be active");
    }

    let spool_clone = spool.clone();
    let ctx_clone = ctx.clone();
    let notify_clone = notify.clone();
    tokio::spawn(async move {
        while let Some(line) = line_rx.recv().await {
            if let Err(err) = ingest_line(&line, &spool_clone, &ctx_clone, &notify_clone).await {
                warn!("ingest failed: {err}");
            }
        }
    });

    // Pre-connect once on startup for lowest latency
    info!("pre-connecting to Rithmic...");
    let handle = session.ensure_connected().await?;
    // Subscribe to order updates for each account individually
    for account_id in ctx.accounts.iter() {
        if let Err(e) = handle.subscribe_order_updates(Some(account_id)).await {
            warn!(
                "failed to subscribe order updates for {}: {}",
                account_id, e
            );
        } else {
            info!("subscribed to order updates for {}", account_id);
        }
    }
    info!("connected and ready");

    let spool_clone = spool.clone();
    let notify_clone = notify.clone();
    tokio::spawn(async move {
        if let Err(err) = worker_loop(spool_clone, notify_clone, session, ctx, spool_cfg).await {
            error!("worker loop stopped: {err}");
        }
    });

    // Wait for shutdown signal
    tokio::signal::ctrl_c().await.ok();
    info!("shutdown signal received, closing...");
    // Session will be dropped, which closes the connection
    Ok(())
}

async fn worker_loop(
    spool: Spool,
    notify: Arc<Notify>,
    session: RithmicSession,
    ctx: AppContext,
    cfg: SpoolConfig,
) -> Result<()> {
    loop {
        let items = spool.fetch_pending(50).await?;
        if items.is_empty() {
            tokio::select! {
                _ = notify.notified() => {},
                _ = sleep(TokioDuration::from_millis(10)) => {},
            }
            continue;
        }

        for item in items {
            let result = process_payload(&item.payload, &session, &ctx).await;
            match result {
                Ok(_) => spool.mark_done(item.id).await?,
                Err(err) => {
                    let attempts = item.attempts + 1;
                    if attempts >= cfg.max_attempts {
                        spool.mark_failed(item.id, &err.to_string(), true).await?;
                    } else {
                        let delay = retry_delay(cfg.retry_base_secs, cfg.retry_max_secs, attempts);
                        spool.mark_failed(item.id, &err.to_string(), false).await?;
                        spool.schedule_retry(item.id, delay).await?;
                    }
                }
            }
        }
    }
}

async fn ingest_line(
    line: &str,
    spool: &Spool,
    ctx: &AppContext,
    notify: &Arc<Notify>,
) -> Result<()> {
    let trimmed = line.trim();
    if trimmed.is_empty() {
        return Ok(());
    }

    let order: InboundOrder =
        serde_json::from_str(trimmed).with_context(|| format!("invalid JSON: {trimmed}"))?;

    // Skip deduplication for query actions
    let action = order
        .action
        .as_deref()
        .unwrap_or("new")
        .to_ascii_lowercase();
    let is_query =
        action == "history" || action == "orders" || action == "pnl" || action == "balance";

    if !is_query {
        if let Some(max_age) = ctx.max_order_age_secs {
            if let Some(ts) = order.timestamp {
                let now = Utc::now().timestamp();
                if now.saturating_sub(ts) as u64 > max_age {
                    warn!("dropping stale order (age > {max_age}s)");
                    return Ok(());
                }
            }
        }

        let key = dedupe_key(&order, trimmed);
        if spool.seen_key(&key).await? {
            return Ok(());
        }
        spool.insert_key(&key).await?;
    }

    spool.enqueue(trimmed).await?;
    notify.notify_one();
    Ok(())
}

async fn process_payload(payload: &str, session: &RithmicSession, ctx: &AppContext) -> Result<()> {
    let order: InboundOrder = serde_json::from_str(payload)
        .with_context(|| format!("invalid JSON payload: {payload}"))?;

    // Handle special actions that don't need per-account processing
    let action = order
        .action
        .as_deref()
        .unwrap_or("new")
        .to_ascii_lowercase();
    if action == "history" || action == "orders" {
        return query_order_history(session, ctx).await;
    }
    if action == "pnl" || action == "balance" {
        return query_pnl(&session.config, ctx).await;
    }

    // Always copy to all configured accounts (ignore upstream account_ids)
    let accounts = ctx.accounts.as_ref().clone();

    let mut set = tokio::task::JoinSet::new();
    for account_id in accounts {
        let order = order.clone();
        let session = session.clone();
        let ctx = ctx.clone();
        set.spawn(async move {
            submit_order(&order, &account_id, &session, &ctx)
                .await
                .map_err(|e| e.to_string())
        });
    }

    let mut errors = Vec::new();
    while let Some(result) = set.join_next().await {
        match result {
            Ok(Ok(())) => {}
            Ok(Err(err)) => errors.push(err),
            Err(err) => errors.push(err.to_string()),
        }
    }

    if errors.is_empty() {
        Ok(())
    } else {
        Err(anyhow!(errors.join("; ")))
    }
}

async fn submit_order(
    order: &InboundOrder,
    account_id: &str,
    session: &RithmicSession,
    ctx: &AppContext,
) -> Result<()> {
    let action = order.action.clone().unwrap_or_else(|| "new".to_string());
    let action = action.to_ascii_lowercase();

    match action.as_str() {
        "new" | "order" => submit_new(order, account_id, session, ctx).await,
        "cancel" => submit_cancel(order, account_id, session).await,
        "cancel_all" | "flatten" => submit_cancel_all(account_id, session).await,
        "modify" => submit_modify(order, account_id, session).await,
        other => bail!("unsupported action: {other}"),
    }
}

async fn submit_new(
    order: &InboundOrder,
    account_id: &str,
    session: &RithmicSession,
    ctx: &AppContext,
) -> Result<()> {
    let symbol_raw = order
        .symbol
        .as_deref()
        .ok_or_else(|| anyhow!("missing symbol"))?;
    let exchange = order
        .exchange
        .as_deref()
        .ok_or_else(|| anyhow!("missing exchange"))?;
    let side_raw = order
        .side
        .as_deref()
        .ok_or_else(|| anyhow!("missing side"))?;
    let qty = order.qty.ok_or_else(|| anyhow!("missing qty"))?;

    if let Some(max_qty) = ctx.max_qty {
        if qty > max_qty {
            bail!("qty {qty} exceeds max_qty {max_qty}");
        }
    }

    let side = parse_side(side_raw)?;
    let duration = parse_duration(order.tif.as_deref().unwrap_or("day"))?;
    let order_type = parse_order_type(order.order_type.as_deref().unwrap_or("market"))?;

    // Apply symbol mapping (e.g., ES -> MES)
    let symbol_mapped = {
        let base = strip_contract_code(symbol_raw).to_ascii_uppercase();
        if let Some(mapped) = ctx.symbol_map.get(&base) {
            // Replace base symbol, keep contract month/year if present
            let suffix = &symbol_raw[base.len()..];
            format!("{}{}", mapped, suffix)
        } else {
            symbol_raw.to_string()
        }
    };

    let symbol = if ctx.convert_symbols {
        symbol_to_rithmic(&symbol_mapped)
    } else {
        symbol_mapped
    };

    let localid = build_local_id(order.client_id.as_deref(), account_id);

    if is_bracket(order) {
        let stop_ticks = order
            .stop_ticks
            .filter(|v| *v > 0)
            .ok_or_else(|| anyhow!("missing stop_ticks"))?;
        let profit_ticks = order
            .profit_ticks
            .filter(|v| *v > 0)
            .ok_or_else(|| anyhow!("missing profit_ticks"))?;

        let price = match order_type {
            2 => None,
            _ => Some(order.price.ok_or_else(|| anyhow!("missing price"))?),
        };

        let bracket = RithmicBracketOrder {
            action: side,
            duration,
            exchange: exchange.to_string(),
            localid,
            ordertype: order_type,
            price,
            profit_ticks,
            qty,
            stop_ticks,
            symbol,
            account_id: Some(account_id.to_string()),
        };

        if ctx.dry_run {
            info!("dry-run bracket {:?}", bracket);
            return Ok(());
        }

        let handle = session.ensure_connected().await?;
        let send_time = Utc::now();
        let responses = handle
            .place_bracket_order(bracket)
            .await
            .map_err(|e| anyhow!(e))
            .context("place bracket order")?;
        for resp in &responses {
            log_order_response(account_id, resp, send_time);
        }
    } else {
        let (price, stop_price) = match order_type {
            1 => (order.price.ok_or_else(|| anyhow!("missing price"))?, None),
            2 => (order.price.unwrap_or(0.0), None),
            3 => (
                order.price.ok_or_else(|| anyhow!("missing price"))?,
                Some(
                    order
                        .stop_price
                        .ok_or_else(|| anyhow!("missing stop_price"))?,
                ),
            ),
            4 => (order.price.ok_or_else(|| anyhow!("missing price"))?, None),
            _ => bail!("unsupported order type {}", order_type),
        };

        let simple = RithmicOrder {
            action: side,
            duration,
            exchange: exchange.to_string(),
            localid,
            ordertype: order_type,
            price,
            stop_price,
            qty,
            symbol,
            account_id: Some(account_id.to_string()),
        };

        if ctx.dry_run {
            info!("dry-run order {:?}", simple);
            return Ok(());
        }

        let handle = session.ensure_connected().await?;
        let send_time = Utc::now();
        let resp = handle
            .place_order(simple)
            .await
            .map_err(|e| anyhow!(e))
            .context("place order")?;
        log_order_response(account_id, &resp, send_time);
    }

    Ok(())
}

fn log_order_response(
    account_id: &str,
    resp: &rithmic_rs::api::receiver_api::RithmicResponse,
    send_time: chrono::DateTime<Utc>,
) {
    use rithmic_rs::rti::messages::RithmicMessage;
    let recv_time = Utc::now();
    let latency_ms = (recv_time - send_time).num_milliseconds();

    match &resp.message {
        RithmicMessage::ResponseNewOrder(r) => {
            let basket_id = r.basket_id.as_deref().unwrap_or("?");
            let rp_code = r.rp_code.join(",");
            info!(
                "[{}] order accepted basket={} codes={} latency={}ms",
                account_id, basket_id, rp_code, latency_ms
            );
        }
        RithmicMessage::RithmicOrderNotification(n) => {
            let exchange_id = n.exchange_order_id.as_deref().unwrap_or("?");
            let status = n.status.as_deref().unwrap_or("?");
            let fill_price = n
                .avg_fill_price
                .map(|p| format!("{:.2}", p))
                .unwrap_or_else(|| "?".to_string());
            let fill_size = n.total_fill_size.unwrap_or(0);
            info!(
                "[{}] {} exch_id={} fill_price={} fill_size={} latency={}ms",
                account_id, status, exchange_id, fill_price, fill_size, latency_ms
            );
        }
        other => {
            info!(
                "[{}] response {:?} latency={}ms",
                account_id, other, latency_ms
            );
        }
    }
}

async fn submit_cancel(
    order: &InboundOrder,
    account_id: &str,
    session: &RithmicSession,
) -> Result<()> {
    let order_id = order
        .order_id
        .as_deref()
        .ok_or_else(|| anyhow!("missing order_id"))?;

    let cancel = RithmicCancelOrder {
        id: order_id.to_string(),
        account_id: Some(account_id.to_string()),
    };

    let handle = session.ensure_connected().await?;
    handle
        .cancel_order(cancel)
        .await
        .map_err(|e| anyhow!(e))
        .context("cancel order")?;

    Ok(())
}

async fn submit_cancel_all(account_id: &str, session: &RithmicSession) -> Result<()> {
    let handle = session.ensure_connected().await?;
    handle
        .cancel_all_orders_for_account(account_id)
        .await
        .map_err(|e| anyhow!(e))
        .context("cancel all orders")?;
    info!("cancelled all orders for {}", account_id);
    Ok(())
}

async fn submit_modify(
    order: &InboundOrder,
    account_id: &str,
    session: &RithmicSession,
) -> Result<()> {
    let order_id = order
        .order_id
        .as_deref()
        .ok_or_else(|| anyhow!("missing order_id"))?;
    let qty = order.qty.ok_or_else(|| anyhow!("missing qty"))?;
    let symbol = order
        .symbol
        .as_deref()
        .ok_or_else(|| anyhow!("missing symbol"))?;
    let exchange = order
        .exchange
        .as_deref()
        .ok_or_else(|| anyhow!("missing exchange"))?;
    let order_type = parse_order_type(order.order_type.as_deref().unwrap_or("limit"))?;
    let price = order.price.ok_or_else(|| anyhow!("missing price"))?;

    let modified = RithmicModifyOrder {
        id: order_id.to_string(),
        exchange: exchange.to_string(),
        symbol: symbol.to_string(),
        qty,
        price,
        ordertype: order_type,
        account_id: Some(account_id.to_string()),
    };

    let handle = session.ensure_connected().await?;
    handle
        .modify_order(modified)
        .await
        .map_err(|e| anyhow!(e))
        .context("modify order")?;

    Ok(())
}

async fn query_order_history(session: &RithmicSession, ctx: &AppContext) -> Result<()> {
    info!("querying order history from Rithmic...");
    let handle = session.ensure_connected().await?;

    for account_id in ctx.accounts.iter() {
        info!("--- Orders for {} ---", account_id);
        match handle.show_orders_for_account(account_id).await {
            Ok(resp) => {
                if let RithmicMessage::ResponseShowOrders(r) = &resp.message {
                    let rp_code = r.rp_code.join(",");
                    info!("[{}] show_orders response: codes={}", account_id, rp_code);
                }
            }
            Err(e) => warn!("[{}] show_orders failed: {}", account_id, e),
        }
    }

    // Also request today's order history which comes via subscription
    let today = et_date().format("%Y%m%d").to_string();
    info!("requesting order history for {}...", today);
    for account_id in ctx.accounts.iter() {
        if let Err(e) = handle
            .show_order_history_summary_for_account(&today, account_id)
            .await
        {
            warn!("[{}] show_order_history failed: {}", account_id, e);
        }
    }

    info!("order history query complete - check logs for notifications");
    Ok(())
}

async fn query_pnl(config: &RithmicConfig, ctx: &AppContext) -> Result<()> {
    info!("connecting to PnL plant...");
    let pnl_plant = RithmicPnlPlant::connect(config, ConnectStrategy::Simple)
        .await
        .map_err(|e| anyhow!("connect pnl plant: {}", e))?;

    let mut handle = pnl_plant.get_handle();
    handle
        .login()
        .await
        .map_err(|e| anyhow!("pnl login: {}", e))?;
    info!("PnL plant connected");

    // Request P&L snapshots - this triggers updates via subscription
    let _ = handle.pnl_position_snapshots(None).await;

    // Subscribe to get the actual data
    let _ = handle.subscribe_pnl_updates().await;

    // Read updates for a short time
    let timeout = tokio::time::sleep(TokioDuration::from_secs(3));
    tokio::pin!(timeout);

    loop {
        tokio::select! {
            _ = &mut timeout => break,
            result = handle.subscription_receiver.recv() => {
                match result {
                    Ok(resp) => {
                        match &resp.message {
                            RithmicMessage::AccountPnLPositionUpdate(p) => {
                                let account = p.account_id.as_deref().unwrap_or("?");
                                if ctx.accounts.iter().any(|a| a == account) {
                                    let commission = p.rms_account_commission.as_deref().unwrap_or("0");
                                    let open_pnl = p.open_position_pnl.as_deref().unwrap_or("0");
                                    let closed_pnl = p.closed_position_pnl.as_deref().unwrap_or("0");
                                    let open_qty = p.open_position_quantity.unwrap_or(0);
                                    let fill_buy = p.fill_buy_qty.unwrap_or(0);
                                    let fill_sell = p.fill_sell_qty.unwrap_or(0);
                                    info!(
                                        "[PNL-ACCT] {} open_pnl={} closed_pnl={} commission={} open_qty={} fills={}B/{}S",
                                        account, open_pnl, closed_pnl, commission, open_qty, fill_buy, fill_sell
                                    );
                                }
                            }
                            RithmicMessage::InstrumentPnLPositionUpdate(p) => {
                                let account = p.account_id.as_deref().unwrap_or("?");
                                if ctx.accounts.iter().any(|a| a == account) {
                                    let symbol = p.symbol.as_deref().unwrap_or("?");
                                    let day_open = p.day_open_pnl.unwrap_or(0.0);
                                    let day_closed = p.day_closed_pnl.unwrap_or(0.0);
                                    let avg_price = p.avg_open_fill_price.map(|v| format!("{:.2}", v)).unwrap_or_default();
                                    let buy_qty = p.fill_buy_qty.unwrap_or(0);
                                    let sell_qty = p.fill_sell_qty.unwrap_or(0);
                                    info!(
                                        "[PNL-INST] {} {} day_open={} day_closed={} avg_price={} fills={}B/{}S",
                                        account, symbol, day_open, day_closed, avg_price, buy_qty, sell_qty
                                    );
                                }
                            }
                            _ => {}
                        }
                    }
                    Err(_) => break,
                }
            }
        }
    }

    handle
        .disconnect()
        .await
        .map_err(|e| anyhow!("pnl disconnect: {}", e))?;
    info!("PnL query complete");
    Ok(())
}

fn is_bracket(order: &InboundOrder) -> bool {
    order.profit_ticks.unwrap_or(0) > 0 || order.stop_ticks.unwrap_or(0) > 0
}

fn parse_side(value: &str) -> Result<i32> {
    match value.to_ascii_lowercase().as_str() {
        "buy" | "long" => Ok(1),
        "sell" | "short" => Ok(2),
        other => bail!("invalid side: {other}"),
    }
}

fn parse_duration(value: &str) -> Result<i32> {
    match value.to_ascii_lowercase().as_str() {
        "day" | "d" => Ok(1),
        "gtc" => Ok(2),
        other => bail!("invalid tif: {other}"),
    }
}

fn parse_order_type(value: &str) -> Result<i32> {
    match value.to_ascii_lowercase().as_str() {
        "limit" | "lmt" => Ok(1),
        "market" | "mkt" => Ok(2),
        "stop_limit" | "stop-limit" | "sl" => Ok(3),
        "stop_market" | "stop-market" | "sm" => Ok(4),
        other => bail!("invalid order_type: {other}"),
    }
}

fn build_local_id(client_id: Option<&str>, account_id: &str) -> String {
    let suffix = Uuid::new_v4().simple().to_string();
    match client_id {
        Some(id) if !id.trim().is_empty() => format!("{}-{}", id.trim(), account_id),
        _ => format!("copy-{}-{}", account_id, suffix),
    }
}

fn dedupe_key(order: &InboundOrder, raw: &str) -> String {
    if let Some(id) = order.client_id.as_ref() {
        if !id.trim().is_empty() {
            return format!("client:{}", id.trim());
        }
    }
    let mut hasher = Sha256::new();
    hasher.update(raw.as_bytes());
    format!("hash:{}", hex::encode(hasher.finalize()))
}

fn load_config(path: &str) -> Result<ConfigFile> {
    let raw = std::fs::read_to_string(path).with_context(|| format!("read config {path}"))?;
    toml::from_str(&raw).context("parse config")
}

fn build_accounts(cfg: &AccountsConfig) -> Result<Vec<String>> {
    if cfg.ids.is_empty() {
        bail!("accounts.ids is empty");
    }
    let excludes: HashSet<String> = cfg.exclude.iter().map(|v| v.to_ascii_lowercase()).collect();
    let mut accounts = Vec::new();
    for id in &cfg.ids {
        if !excludes.contains(&id.to_ascii_lowercase()) {
            accounts.push(id.clone());
        }
    }
    if accounts.is_empty() {
        bail!("all accounts excluded");
    }
    Ok(accounts)
}

fn build_rithmic_config(cfg: &RithmicConfigFile) -> Result<RithmicConfig> {
    let env_value = cfg.env.trim().to_ascii_lowercase();
    let env = RithmicEnv::from_str(&env_value)
        .map_err(|e| anyhow!(e))
        .context("invalid rithmic.env")?;

    let legacy = load_legacy_rithmic(cfg, &env);

    let system = cfg
        .system
        .clone()
        .or_else(|| env::var("RITHMIC_SYSTEM").ok())
        .or_else(|| legacy.as_ref().and_then(|c| c.system.clone()))
        .unwrap_or_else(|| default_system_name(&env).to_string());

    let user = cfg
        .user
        .clone()
        .or_else(|| env::var("RITHMIC_USER").ok())
        .or_else(|| legacy.as_ref().and_then(|c| c.user.clone()))
        .ok_or_else(|| anyhow!("missing rithmic.user / RITHMIC_USER"))?;
    let password = cfg
        .password
        .clone()
        .or_else(|| env::var("RITHMIC_PASSWORD").ok())
        .or_else(|| legacy.as_ref().and_then(|c| c.password.clone()))
        .ok_or_else(|| anyhow!("missing rithmic.password / RITHMIC_PASSWORD"))?;
    let fcm_id = cfg
        .fcm_id
        .clone()
        .or_else(|| env::var("RITHMIC_FCM_ID").ok())
        .or_else(|| legacy.as_ref().and_then(|c| c.fcm_id.clone()))
        .ok_or_else(|| anyhow!("missing rithmic.fcm_id / RITHMIC_FCM_ID"))?;
    let ib_id = cfg
        .ib_id
        .clone()
        .or_else(|| env::var("RITHMIC_IB_ID").ok())
        .or_else(|| legacy.as_ref().and_then(|c| c.ib_id.clone()))
        .ok_or_else(|| anyhow!("missing rithmic.ib_id / RITHMIC_IB_ID"))?;

    let (default_url, default_alt) = default_rithmic_urls(&env);
    let url = cfg
        .url
        .clone()
        .or_else(|| env::var("RITHMIC_URL").ok())
        .or_else(|| legacy.as_ref().and_then(|c| c.url.clone()))
        .unwrap_or_else(|| default_url.to_string());
    let alt_url = cfg
        .alt_url
        .clone()
        .or_else(|| env::var("RITHMIC_ALT_URL").ok())
        .or_else(|| legacy.as_ref().and_then(|c| c.alt_url.clone()))
        .unwrap_or_else(|| default_alt.to_string());

    let mut builder = RithmicConfig::builder(env)
        .user(user)
        .password(password)
        .system_name(system)
        .fcm_id(fcm_id)
        .ib_id(ib_id)
        .url(url)
        .beta_url(alt_url);

    if let Some(account_id) = cfg
        .account_id
        .clone()
        .or_else(|| env::var("RITHMIC_ACCOUNT_ID").ok())
        .or_else(|| legacy.as_ref().and_then(|c| c.account_id.clone()))
    {
        if !account_id.trim().is_empty() {
            builder = builder.account_id(account_id);
        }
    }

    builder.build().map_err(|e| anyhow!(e))
}

#[derive(Debug, Default, Clone)]
struct LegacyRithmicCreds {
    system: Option<String>,
    user: Option<String>,
    password: Option<String>,
    account_id: Option<String>,
    fcm_id: Option<String>,
    ib_id: Option<String>,
    url: Option<String>,
    alt_url: Option<String>,
}

fn load_legacy_rithmic(cfg: &RithmicConfigFile, _env: &RithmicEnv) -> Option<LegacyRithmicCreds> {
    let candidates: Vec<PathBuf> = cfg
        .credentials_file
        .as_ref()
        .map(PathBuf::from)
        .into_iter()
        .collect();

    for path in candidates {
        if let Ok(creds) = read_legacy_rithmic(&path) {
            if creds.user.is_some() || creds.password.is_some() || creds.fcm_id.is_some() {
                return Some(creds);
            }
        }
    }
    None
}

fn read_legacy_rithmic(path: &Path) -> Result<LegacyRithmicCreds> {
    let raw = std::fs::read_to_string(path).with_context(|| format!("read {}", path.display()))?;
    let value: toml::Value = toml::from_str(&raw)?;

    let mut creds = LegacyRithmicCreds::default();

    if let Some(table) = value.get("rithmic").and_then(|v| v.as_table()) {
        creds.system = table
            .get("system")
            .and_then(|v| v.as_str())
            .map(|s| s.to_string());
        creds.user = table
            .get("user")
            .and_then(|v| v.as_str())
            .map(|s| s.to_string());
        creds.password = table
            .get("password")
            .and_then(|v| v.as_str())
            .map(|s| s.to_string());
        creds.account_id = table
            .get("account_id")
            .and_then(|v| v.as_str())
            .map(|s| s.to_string());
        creds.fcm_id = table
            .get("fcm_id")
            .and_then(|v| v.as_str())
            .map(|s| s.to_string());
        creds.ib_id = table
            .get("ib_id")
            .and_then(|v| v.as_str())
            .map(|s| s.to_string());
        creds.url = table
            .get("url")
            .and_then(|v| v.as_str())
            .map(|s| s.to_string());
        creds.alt_url = table
            .get("alt_url")
            .and_then(|v| v.as_str())
            .map(|s| s.to_string());
    }

    creds.system = creds.system.or_else(|| {
        value
            .get("rithmic_system")
            .and_then(|v| v.as_str())
            .map(|s| s.to_string())
    });
    creds.user = creds.user.or_else(|| {
        value
            .get("rithmic_user")
            .and_then(|v| v.as_str())
            .map(|s| s.to_string())
    });
    creds.password = creds.password.or_else(|| {
        value
            .get("rithmic_password")
            .and_then(|v| v.as_str())
            .map(|s| s.to_string())
    });
    creds.account_id = creds.account_id.or_else(|| {
        value
            .get("rithmic_account_id")
            .and_then(|v| v.as_str())
            .map(|s| s.to_string())
    });
    creds.fcm_id = creds.fcm_id.or_else(|| {
        value
            .get("rithmic_fcm_id")
            .and_then(|v| v.as_str())
            .map(|s| s.to_string())
    });
    creds.ib_id = creds.ib_id.or_else(|| {
        value
            .get("rithmic_ib_id")
            .and_then(|v| v.as_str())
            .map(|s| s.to_string())
    });

    Ok(creds)
}

fn default_rithmic_urls(env: &RithmicEnv) -> (&'static str, &'static str) {
    match env {
        RithmicEnv::Live => (
            "wss://rprotocol.rithmic.com:443",
            "wss://rprotocol-colo75.rithmic.com:443",
        ),
        RithmicEnv::Test => (
            "wss://rituz00100.rithmic.com:443",
            "wss://rituz00100.rithmic.com:443",
        ),
        RithmicEnv::Demo => (
            "wss://rprotocol.rithmic.com:443",
            "wss://rprotocol-colo75.rithmic.com:443",
        ),
    }
}

fn default_system_name(env: &RithmicEnv) -> &'static str {
    match env {
        RithmicEnv::Live => "Rithmic 01",
        RithmicEnv::Demo => "Rithmic Paper Trading",
        RithmicEnv::Test => "Rithmic Test",
    }
}

fn default_spool_path() -> String {
    "spool.db".to_string()
}

fn default_max_attempts() -> u32 {
    10
}

fn default_retry_base() -> u64 {
    2
}

fn default_retry_max() -> u64 {
    60
}

fn default_true() -> bool {
    true
}

fn retry_delay(base: u64, max: u64, attempt: u32) -> u64 {
    let exp = base.saturating_mul(2u64.saturating_pow(attempt.saturating_sub(1)));
    exp.min(max)
}

async fn read_stdin(tx: mpsc::UnboundedSender<String>) -> Result<()> {
    let stdin = tokio::io::stdin();
    let mut reader = TokioBufReader::new(stdin).lines();
    while let Some(line) = reader.next_line().await? {
        if !line.trim().is_empty() {
            let _ = tx.send(line);
        }
    }
    Ok(())
}

async fn listen_tcp(addr: &str, tx: mpsc::UnboundedSender<String>) -> Result<()> {
    let listener = TcpListener::bind(addr)
        .await
        .with_context(|| format!("bind listener {addr}"))?;
    info!("tcp listening on {addr}");
    loop {
        let (stream, peer) = listener.accept().await.context("accept")?;
        let tx = tx.clone();
        tokio::spawn(async move {
            if let Err(err) = handle_stream(stream, peer, tx).await {
                warn!("connection {peer} closed: {err}");
            }
        });
    }
}

async fn handle_stream(
    stream: TcpStream,
    addr: SocketAddr,
    tx: mpsc::UnboundedSender<String>,
) -> Result<()> {
    let mut reader = TokioBufReader::new(stream).lines();
    while let Some(line) = reader.next_line().await? {
        if !line.trim().is_empty() {
            let _ = tx.send(line);
        }
    }
    info!("tcp connection {addr} closed");
    Ok(())
}

fn tail_file_loop(path: &str, spool: Spool, tx: mpsc::UnboundedSender<String>) -> Result<()> {
    let path = PathBuf::from(path);
    let source_key = format!("tail:{}", path.display());

    loop {
        if !path.exists() {
            thread::sleep(StdDuration::from_secs(1));
            continue;
        }

        let mut file = File::open(&path).with_context(|| format!("open {}", path.display()))?;
        let mut offset = spool.get_offset(&source_key)?;
        let metadata = file.metadata()?;
        if offset > metadata.len() {
            offset = 0;
        }
        file.seek(SeekFrom::Start(offset))?;

        let mut reader = BufReader::new(file);
        let mut line = String::new();
        loop {
            line.clear();
            let bytes = reader.read_line(&mut line)?;
            if bytes == 0 {
                break;
            }
            offset += bytes as u64;
            spool.set_offset(&source_key, offset)?;
            let trimmed = line.trim();
            if !trimmed.is_empty() {
                let _ = tx.send(trimmed.to_string());
            }
        }

        thread::sleep(StdDuration::from_millis(10));
    }
}

#[derive(Clone)]
struct RithmicSession {
    config: RithmicConfig,
    handle: Arc<Mutex<Option<Arc<rithmic_rs::plants::order_plant::RithmicOrderPlantHandle>>>>,
    spool: Option<Spool>,
}

impl RithmicSession {
    fn new(config: RithmicConfig, spool: Option<Spool>) -> Self {
        Self {
            config,
            handle: Arc::new(Mutex::new(None)),
            spool,
        }
    }

    async fn ensure_connected(
        &self,
    ) -> Result<Arc<rithmic_rs::plants::order_plant::RithmicOrderPlantHandle>> {
        if let Some(handle) = self.handle.lock().unwrap().clone() {
            return Ok(handle);
        }
        let order_plant = RithmicOrderPlant::connect(&self.config, ConnectStrategy::Retry)
            .await
            .map_err(|e| anyhow!(e.to_string()))
            .context("connect order plant")?;

        let handle = Arc::new(order_plant.get_handle());
        let monitor_handle = order_plant.get_handle();
        handle
            .login()
            .await
            .map_err(|e: String| anyhow!(e))
            .context("rithmic login")?;

        // Note: Per-account subscriptions happen in main() after connect
        self.spawn_monitor(monitor_handle);
        *self.handle.lock().unwrap() = Some(handle.clone());
        Ok(handle)
    }

    async fn handle(
        &self,
    ) -> Result<Arc<rithmic_rs::plants::order_plant::RithmicOrderPlantHandle>> {
        self.ensure_connected().await
    }

    fn spawn_monitor(&self, mut handle: rithmic_rs::plants::order_plant::RithmicOrderPlantHandle) {
        let state = self.handle.clone();
        let spool = self.spool.clone();
        tokio::spawn(async move {
            loop {
                match handle.subscription_receiver.recv().await {
                    Ok(resp) => {
                        if let Some(err) = &resp.error {
                            warn!("rithmic update error ({}): {}", resp.source, err);
                        }
                        match &resp.message {
                            RithmicMessage::RithmicOrderNotification(n) => {
                                let account = n.account_id.as_deref().unwrap_or("?");
                                let status = n.status.as_deref().unwrap_or("?");
                                let exch_id = n.exchange_order_id.as_deref().unwrap_or("?");
                                let basket = n.basket_id.as_deref().unwrap_or("?");
                                let fill_price = n
                                    .avg_fill_price
                                    .map(|p| format!("{:.2}", p))
                                    .unwrap_or_default();
                                let fill_qty = n.total_fill_size.unwrap_or(0);
                                let symbol = n.symbol.as_deref().unwrap_or("?");
                                if fill_qty > 0
                                    || status.contains("Fill")
                                    || status.contains("Complete")
                                {
                                    info!(
                                        "[FILL] {} {} status={} exch={} basket={} price={} qty={}",
                                        account,
                                        symbol,
                                        status,
                                        exch_id,
                                        basket,
                                        fill_price,
                                        fill_qty
                                    );
                                } else {
                                    info!(
                                        "[ORDER] {} {} status={} exch={} basket={}",
                                        account, symbol, status, exch_id, basket
                                    );
                                }
                            }
                            RithmicMessage::ExchangeOrderNotification(n) => {
                                let account = n.account_id.as_deref().unwrap_or("?");
                                let status = n.report_type.as_deref().unwrap_or("?");
                                let exch_id = n.exchange_order_id.as_deref().unwrap_or("?");
                                let fill_price = n.fill_price;
                                let fill_qty = n.fill_size.unwrap_or(0);
                                let fill_time_str = n.fill_time.as_deref().unwrap_or("");
                                info!(
                                    "[EXCH] {} status={} exch={} fill_price={} fill_qty={} fill_time={}",
                                    account,
                                    status,
                                    exch_id,
                                    fill_price.map(|p| format!("{:.2}", p)).unwrap_or_default(),
                                    fill_qty,
                                    fill_time_str
                                );
                                // Store fills to DB
                                if status == "fill" && fill_qty > 0 {
                                    if let (Some(price), Some(sp)) = (fill_price, spool.as_ref()) {
                                        // Parse fill_time from Rithmic (format: "YYYYMMDDHHMMSS" or similar)
                                        let filled_at = parse_rithmic_time(fill_time_str)
                                            .unwrap_or_else(|| Utc::now().timestamp());
                                        let _ = sp.insert_fill_sync(
                                            account,
                                            n.symbol.as_deref().unwrap_or("?"),
                                            n.exchange.as_deref(),
                                            n.transaction_type
                                                .map(|t| if t == 1 { "buy" } else { "sell" }),
                                            fill_qty,
                                            price,
                                            n.basket_id.as_deref(),
                                            n.exchange_order_id.as_deref(),
                                            Some(status),
                                            filled_at,
                                        );
                                    }
                                }
                            }
                            RithmicMessage::ConnectionError => {
                                error!(
                                    "rithmic connection error ({}): {}",
                                    resp.source,
                                    resp.error.clone().unwrap_or_else(|| "unknown".to_string())
                                );
                                *state.lock().unwrap() = None;
                                break;
                            }
                            _ => {}
                        }
                    }
                    Err(_) => {
                        *state.lock().unwrap() = None;
                        break;
                    }
                }
            }
        });
    }
}

impl Clone for Spool {
    fn clone(&self) -> Self {
        Self {
            conn: self.conn.clone(),
        }
    }
}

impl Spool {
    fn open(path: &str) -> Result<Self> {
        let conn = Connection::open(path).with_context(|| format!("open spool db {path}"))?;
        conn.execute_batch(
            "
            CREATE TABLE IF NOT EXISTS ingest_offsets (
                source TEXT PRIMARY KEY,
                offset INTEGER NOT NULL
            );
            CREATE TABLE IF NOT EXISTS order_dedupe (
                key TEXT PRIMARY KEY,
                seen_at INTEGER NOT NULL
            );
            CREATE TABLE IF NOT EXISTS order_queue (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                payload TEXT NOT NULL,
                status TEXT NOT NULL,
                attempts INTEGER NOT NULL DEFAULT 0,
                last_error TEXT,
                next_attempt_at INTEGER NOT NULL DEFAULT 0,
                created_at INTEGER NOT NULL,
                updated_at INTEGER NOT NULL
            );
            CREATE TABLE IF NOT EXISTS fills (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                account_id TEXT NOT NULL,
                symbol TEXT NOT NULL,
                exchange TEXT,
                side TEXT,
                qty INTEGER NOT NULL,
                price REAL NOT NULL,
                basket_id TEXT,
                exchange_order_id TEXT,
                status TEXT,
                filled_at INTEGER NOT NULL,
                created_at INTEGER NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_fills_account ON fills(account_id);
            CREATE INDEX IF NOT EXISTS idx_fills_filled_at ON fills(filled_at);
            CREATE UNIQUE INDEX IF NOT EXISTS idx_fills_exch_id ON fills(exchange_order_id) WHERE exchange_order_id IS NOT NULL;
            "
        )?;
        Ok(Self {
            conn: Arc::new(Mutex::new(conn)),
        })
    }

    fn get_offset(&self, source: &str) -> Result<u64> {
        let conn = self.conn.lock().unwrap();
        let offset: Option<u64> = conn
            .query_row(
                "SELECT offset FROM ingest_offsets WHERE source = ?1",
                params![source],
                |row| row.get(0),
            )
            .optional()?;
        Ok(offset.unwrap_or(0))
    }

    fn set_offset(&self, source: &str, offset: u64) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "INSERT INTO ingest_offsets (source, offset) VALUES (?1, ?2)
             ON CONFLICT(source) DO UPDATE SET offset = excluded.offset",
            params![source, offset],
        )?;
        Ok(())
    }

    async fn seen_key(&self, key: &str) -> Result<bool> {
        let key = key.to_string();
        let conn = self.conn.clone();
        tokio::task::spawn_blocking(move || {
            let conn = conn.lock().unwrap();
            let exists: Option<u64> = conn
                .query_row(
                    "SELECT 1 FROM order_dedupe WHERE key = ?1",
                    params![key],
                    |row| row.get(0),
                )
                .optional()?;
            Ok::<_, rusqlite::Error>(exists.is_some())
        })
        .await
        .context("dedupe lookup")?
        .map_err(|e| anyhow!(e))
    }

    async fn insert_key(&self, key: &str) -> Result<()> {
        let key = key.to_string();
        let conn = self.conn.clone();
        tokio::task::spawn_blocking(move || {
            let conn = conn.lock().unwrap();
            conn.execute(
                "INSERT OR IGNORE INTO order_dedupe (key, seen_at) VALUES (?1, ?2)",
                params![key, Utc::now().timestamp()],
            )?;
            Ok::<_, rusqlite::Error>(())
        })
        .await
        .context("dedupe insert")?
        .map_err(|e| anyhow!(e))
    }

    async fn enqueue(&self, payload: &str) -> Result<i64> {
        let payload = payload.to_string();
        let conn = self.conn.clone();
        tokio::task::spawn_blocking(move || {
            let conn = conn.lock().unwrap();
            let now = Utc::now().timestamp();
            conn.execute(
                "INSERT INTO order_queue (payload, status, attempts, next_attempt_at, created_at, updated_at)
                 VALUES (?1, 'pending', 0, 0, ?2, ?2)",
                params![payload, now],
            )?;
            Ok::<_, rusqlite::Error>(conn.last_insert_rowid())
        })
        .await
        .context("enqueue order")?
        .map_err(|e| anyhow!(e))
    }

    async fn fetch_pending(&self, limit: i64) -> Result<Vec<QueueItem>> {
        let conn = self.conn.clone();
        tokio::task::spawn_blocking(move || {
            let conn = conn.lock().unwrap();
            let mut stmt = conn.prepare(
                "SELECT id, payload, attempts FROM order_queue
                 WHERE status = 'pending' AND next_attempt_at <= ?1
                 ORDER BY id ASC LIMIT ?2",
            )?;
            let rows = stmt.query_map(params![Utc::now().timestamp(), limit], |row| {
                Ok(QueueItem {
                    id: row.get(0)?,
                    payload: row.get(1)?,
                    attempts: row.get::<_, i64>(2)? as u32,
                })
            })?;
            let mut out = Vec::new();
            for row in rows {
                out.push(row?);
            }
            Ok::<_, rusqlite::Error>(out)
        })
        .await
        .context("fetch pending")?
        .map_err(|e| anyhow!(e))
    }

    async fn mark_done(&self, id: i64) -> Result<()> {
        let conn = self.conn.clone();
        tokio::task::spawn_blocking(move || {
            let conn = conn.lock().unwrap();
            conn.execute(
                "UPDATE order_queue SET status = 'done', updated_at = ?2 WHERE id = ?1",
                params![id, Utc::now().timestamp()],
            )?;
            Ok::<_, rusqlite::Error>(())
        })
        .await
        .context("mark done")?
        .map_err(|e| anyhow!(e))
    }

    async fn mark_failed(&self, id: i64, err: &str, terminal: bool) -> Result<()> {
        let err = err.to_string();
        let conn = self.conn.clone();
        tokio::task::spawn_blocking(move || {
            let conn = conn.lock().unwrap();
            conn.execute(
                "UPDATE order_queue SET status = ?2, attempts = attempts + 1, last_error = ?3, updated_at = ?4 WHERE id = ?1",
                params![id, if terminal { "failed" } else { "pending" }, err, Utc::now().timestamp()],
            )?;
            Ok::<_, rusqlite::Error>(())
        })
        .await
        .context("mark failed")?
        .map_err(|e| anyhow!(e))
    }

    async fn schedule_retry(&self, id: i64, delay_secs: u64) -> Result<()> {
        let conn = self.conn.clone();
        tokio::task::spawn_blocking(move || {
            let conn = conn.lock().unwrap();
            let next = Utc::now().timestamp() + delay_secs as i64;
            conn.execute(
                "UPDATE order_queue SET next_attempt_at = ?2 WHERE id = ?1",
                params![id, next],
            )?;
            Ok::<_, rusqlite::Error>(())
        })
        .await
        .context("schedule retry")?
        .map_err(|e| anyhow!(e))
    }

    fn insert_fill_sync(
        &self,
        account_id: &str,
        symbol: &str,
        exchange: Option<&str>,
        side: Option<&str>,
        qty: i32,
        price: f64,
        basket_id: Option<&str>,
        exchange_order_id: Option<&str>,
        status: Option<&str>,
        filled_at: i64,
    ) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        // Use INSERT OR IGNORE to skip duplicates (same exchange_order_id)
        conn.execute(
            "INSERT OR IGNORE INTO fills (account_id, symbol, exchange, side, qty, price, basket_id, exchange_order_id, status, filled_at, created_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)",
            params![
                account_id,
                symbol,
                exchange,
                side,
                qty,
                price,
                basket_id,
                exchange_order_id,
                status,
                filled_at,
                Utc::now().timestamp()
            ],
        )?;
        Ok(())
    }

    fn get_fills(&self, limit: i64) -> Result<Vec<FillRecord>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare(
            "SELECT account_id, symbol, side, qty, price, basket_id, exchange_order_id, status, filled_at
             FROM fills ORDER BY filled_at DESC LIMIT ?1"
        )?;
        let rows = stmt.query_map(params![limit], |row| {
            Ok(FillRecord {
                account_id: row.get(0)?,
                symbol: row.get(1)?,
                side: row.get(2)?,
                qty: row.get(3)?,
                price: row.get(4)?,
                basket_id: row.get(5)?,
                exchange_order_id: row.get(6)?,
                status: row.get(7)?,
                filled_at: row.get(8)?,
            })
        })?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row?);
        }
        Ok(out)
    }
}

#[derive(Debug)]
struct FillRecord {
    account_id: String,
    symbol: String,
    side: Option<String>,
    qty: i32,
    price: f64,
    basket_id: Option<String>,
    exchange_order_id: Option<String>,
    status: Option<String>,
    filled_at: i64,
}

fn et_date() -> NaiveDate {
    chrono::Utc::now().with_timezone(&New_York).date_naive()
}

/// Parse Rithmic fill_time string to Unix timestamp
/// Rithmic format is typically "YYYYMMDDHHMMSS" or "YYYYMMDD HH:MM:SS" in UTC
fn parse_rithmic_time(time_str: &str) -> Option<i64> {
    if time_str.is_empty() {
        return None;
    }

    // Try format: "YYYYMMDDHHMMSS" (14 chars, no separators)
    if time_str.len() == 14 && time_str.chars().all(|c| c.is_ascii_digit()) {
        if let Ok(dt) = chrono::NaiveDateTime::parse_from_str(time_str, "%Y%m%d%H%M%S") {
            return Some(dt.and_utc().timestamp());
        }
    }

    // Try format: "YYYYMMDD HH:MM:SS" or "YYYY-MM-DD HH:MM:SS"
    if let Ok(dt) = chrono::NaiveDateTime::parse_from_str(time_str, "%Y%m%d %H:%M:%S") {
        return Some(dt.and_utc().timestamp());
    }
    if let Ok(dt) = chrono::NaiveDateTime::parse_from_str(time_str, "%Y-%m-%d %H:%M:%S") {
        return Some(dt.and_utc().timestamp());
    }

    // Try ISO format
    if let Ok(dt) = chrono::DateTime::parse_from_rfc3339(time_str) {
        return Some(dt.timestamp());
    }

    // Log unrecognized format for debugging
    warn!("unrecognized fill_time format: {}", time_str);
    None
}

fn month_code_from_name(token: &str) -> Option<char> {
    match token.to_ascii_lowercase().as_str() {
        "jan" => Some('F'),
        "feb" => Some('G'),
        "mar" => Some('H'),
        "apr" => Some('J'),
        "may" => Some('K'),
        "jun" => Some('M'),
        "jul" => Some('N'),
        "aug" => Some('Q'),
        "sep" => Some('U'),
        "oct" => Some('V'),
        "nov" => Some('X'),
        "dec" => Some('Z'),
        _ => None,
    }
}

fn parse_contract_token(token: &str) -> Option<(String, char, String)> {
    if token.is_empty() {
        return None;
    }

    let upper = token.to_ascii_uppercase();

    if upper.len() >= 3 {
        let (prefix, rest) = upper.split_at(3);
        if let Some(month) = month_code_from_name(prefix) {
            if !rest.is_empty() && rest.chars().all(|c| c.is_ascii_digit()) {
                return Some((String::new(), month, rest.to_string()));
            }
        }
    }

    let bytes = upper.as_bytes();
    if bytes.len() < 3 {
        return None;
    }

    let mut idx = bytes.len();
    let mut digits = 0;
    while digits < 2 && idx > 0 && bytes[idx - 1].is_ascii_digit() {
        digits += 1;
        idx -= 1;
    }

    if digits == 0 || idx == 0 {
        return None;
    }

    let month = (bytes[idx - 1] as char).to_ascii_uppercase();
    if !MONTH_CODES.contains(&month) {
        return None;
    }

    let base = upper[..idx - 1].to_string();
    let year_digits = upper[idx..].to_string();
    Some((base, month, year_digits))
}

fn front_month_year_month(date: NaiveDate) -> (i32, u32) {
    let (exp_year, exp_month) = {
        let mut year = date.year();
        let month = date.month();

        let next_quarter = QUARTERLY_MONTHS
            .iter()
            .find(|&&m| m >= month)
            .copied()
            .unwrap_or_else(|| {
                year += 1;
                3
            });

        (year, next_quarter)
    };

    let expiration = third_friday(exp_year, exp_month);
    let rollover = {
        let mut d = expiration - Duration::days(8);
        while d.weekday() != Weekday::Thu {
            d = d.pred_opt().unwrap();
        }
        d
    };

    if date >= rollover {
        let next_idx = QUARTERLY_MONTHS
            .iter()
            .position(|&m| m == exp_month)
            .unwrap();
        if next_idx == QUARTERLY_MONTHS.len() - 1 {
            (exp_year + 1, 3)
        } else {
            (exp_year, QUARTERLY_MONTHS[next_idx + 1])
        }
    } else {
        (exp_year, exp_month)
    }
}

fn parse_contract_suffix(symbol: &str) -> Option<(String, char, String)> {
    if symbol.contains('.') {
        return None;
    }

    let (base, month, year_digits) = parse_contract_token(symbol)?;
    if base.is_empty() {
        return None;
    }

    Some((base, month, year_digits))
}

fn month_code(month: u32) -> char {
    match month {
        3 => 'H',
        6 => 'M',
        9 => 'U',
        12 => 'Z',
        _ => panic!("invalid quarterly month: {}", month),
    }
}

fn third_friday(year: i32, month: u32) -> NaiveDate {
    let first_day = NaiveDate::from_ymd_opt(year, month, 1).unwrap();
    let first_friday = {
        let mut d = first_day;
        while d.weekday() != Weekday::Fri {
            d = d.succ_opt().unwrap();
        }
        d
    };

    first_friday + Duration::days(14)
}

fn strip_contract_code(symbol: &str) -> &str {
    if symbol.contains('.') {
        return symbol;
    }

    let bytes = symbol.as_bytes();
    if bytes.len() < 3 {
        return symbol;
    }

    let mut idx = bytes.len();
    let mut digits = 0;
    while digits < 2 && idx > 0 && bytes[idx - 1].is_ascii_digit() {
        digits += 1;
        idx -= 1;
    }

    if digits == 0 || idx == 0 {
        return symbol;
    }

    let month = (bytes[idx - 1] as char).to_ascii_uppercase();
    if !MONTH_CODES.contains(&month) {
        return symbol;
    }

    if idx <= 1 {
        return symbol;
    }

    &symbol[..idx - 1]
}

fn symbol_to_rithmic(symbol: &str) -> String {
    symbol_to_rithmic_for_date(symbol, et_date())
}

fn symbol_to_rithmic_for_date(symbol: &str, date: NaiveDate) -> String {
    let symbol = symbol.to_ascii_uppercase();
    if symbol.starts_with("CON.") {
        let parts: Vec<&str> = symbol.split('.').collect();
        if parts.len() >= 5 {
            let root = parts[3];
            let month_year = parts[4];
            let root_parsed = parse_contract_token(root);

            if let Some((base, month, year_digits)) = parse_contract_token(month_year) {
                let base = if base.is_empty() {
                    root_parsed
                        .as_ref()
                        .map(|(b, _, _)| b.clone())
                        .filter(|b| !b.is_empty())
                        .unwrap_or_else(|| root.to_string())
                } else {
                    base
                };
                if !base.is_empty() {
                    let year_digit = year_digits.chars().last().unwrap();
                    return format!("{}{}{}", base, month, year_digit);
                }
            }

            if let Some((base, month, year_digits)) = root_parsed {
                if !base.is_empty() {
                    let year_digit = year_digits.chars().last().unwrap();
                    return format!("{}{}{}", base, month, year_digit);
                }
            }
        }
    }

    if let Some((base, month, year_digits)) = parse_contract_suffix(&symbol) {
        let year_digit = year_digits.chars().last().unwrap();
        return format!("{}{}{}", base, month, year_digit);
    }

    let base = strip_contract_code(&symbol).to_ascii_uppercase();
    let (year, month) = front_month_year_month(date);
    format!("{}{}{}", base, month_code(month), year % 10)
}
