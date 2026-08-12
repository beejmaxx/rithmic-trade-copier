use anyhow::{Result, anyhow};
use crossterm::{
    event::{self, DisableMouseCapture, EnableMouseCapture, Event, KeyCode, KeyEventKind},
    execute,
    terminal::{EnterAlternateScreen, LeaveAlternateScreen, disable_raw_mode, enable_raw_mode},
};
use ratatui::{
    Frame, Terminal,
    layout::{Constraint, Direction, Layout},
    prelude::*,
    style::{Color, Modifier, Style},
    text::{Line, Span},
    widgets::{Block, Borders, Cell, Paragraph, Row, Table},
};
use rithmic_rs::{
    ConnectStrategy,
    config::{RithmicConfig, RithmicEnv},
    plants::ticker_plant::RithmicTickerPlant,
    rti::messages::RithmicMessage,
    ws::RithmicStream,
};
use std::{
    collections::HashMap,
    env, io,
    str::FromStr,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::sync::mpsc;

#[derive(Clone, Default)]
struct Quote {
    symbol: String,
    bid: Option<f64>,
    bid_size: Option<i32>,
    ask: Option<f64>,
    ask_size: Option<i32>,
    last: Option<f64>,
    last_size: Option<i32>,
    volume: Option<i64>,
    high: Option<f64>,
    low: Option<f64>,
    open: Option<f64>,
    close: Option<f64>,
    change: Option<f64>,
    updated_at: Option<String>,
}

struct App {
    quotes: Arc<Mutex<HashMap<String, Quote>>>,
    symbols: Vec<String>,
    status: Arc<Mutex<String>>,
    selected: usize,
    input_mode: bool,
    input_buffer: String,
}

impl App {
    fn new(symbols: Vec<String>) -> Self {
        let mut quotes = HashMap::new();
        for sym in &symbols {
            quotes.insert(
                sym.clone(),
                Quote {
                    symbol: sym.clone(),
                    ..Default::default()
                },
            );
        }
        Self {
            quotes: Arc::new(Mutex::new(quotes)),
            symbols,
            status: Arc::new(Mutex::new("Connecting...".to_string())),
            selected: 0,
            input_mode: false,
            input_buffer: String::new(),
        }
    }

    fn add_symbol(&mut self, symbol: String) -> bool {
        let symbol = symbol.to_uppercase();
        if !self.symbols.contains(&symbol) {
            self.symbols.push(symbol.clone());
            self.quotes.lock().unwrap().insert(
                symbol.clone(),
                Quote {
                    symbol,
                    ..Default::default()
                },
            );
            true
        } else {
            false
        }
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    // Default symbols (H6 = March 2026 front month)
    let symbols = vec!["MESH6".to_string(), "ESH6".to_string(), "NQH6".to_string()];
    let mut app = App::new(symbols.clone());

    // Channel for new symbol subscriptions
    let (sub_tx, mut sub_rx) = mpsc::unbounded_channel::<String>();

    // Start market data connection in background
    let quotes = app.quotes.clone();
    let status = app.status.clone();
    let symbols_for_task = symbols.clone();

    let status_clone = app.status.clone();
    tokio::spawn(async move {
        if let Err(e) = run_market_data(quotes, status, symbols_for_task, sub_rx).await {
            *status_clone.lock().unwrap() = format!("Error: {}", e);
        }
    });

    // Run TUI
    enable_raw_mode()?;
    let mut stdout = io::stdout();
    execute!(stdout, EnterAlternateScreen, EnableMouseCapture)?;
    let backend = CrosstermBackend::new(stdout);
    let mut terminal = Terminal::new(backend)?;

    let result = run_tui(&mut terminal, &mut app, sub_tx);

    disable_raw_mode()?;
    execute!(
        terminal.backend_mut(),
        LeaveAlternateScreen,
        DisableMouseCapture
    )?;
    terminal.show_cursor()?;

    if let Err(err) = result {
        eprintln!("Error: {err}");
    }

    Ok(())
}

async fn run_market_data(
    quotes: Arc<Mutex<HashMap<String, Quote>>>,
    status: Arc<Mutex<String>>,
    initial_symbols: Vec<String>,
    mut sub_rx: mpsc::UnboundedReceiver<String>,
) -> Result<()> {
    // Build config from environment or config file
    let config = build_config()?;

    *status.lock().unwrap() = "Connecting to Rithmic...".to_string();

    let ticker_plant = RithmicTickerPlant::connect(&config, ConnectStrategy::Retry)
        .await
        .map_err(|e| anyhow!("connect: {}", e))?;

    let mut handle = ticker_plant.get_handle();

    *status.lock().unwrap() = "Logging in...".to_string();
    handle.login().await.map_err(|e| anyhow!("login: {}", e))?;

    *status.lock().unwrap() = "Subscribing...".to_string();

    // Subscribe to initial symbols
    for symbol in &initial_symbols {
        let _ = handle.subscribe(symbol, "CME").await;
    }

    *status.lock().unwrap() = format!("Connected - {} symbols", initial_symbols.len());

    loop {
        tokio::select! {
            // Handle new subscription requests
            Some(symbol) = sub_rx.recv() => {
                if let Ok(_) = handle.subscribe(&symbol, "CME").await {
                    let count = quotes.lock().unwrap().len();
                    *status.lock().unwrap() = format!("Connected - {} symbols", count);
                }
            }
            // Handle market data updates
            result = handle.subscription_receiver.recv() => {
                match result {
                    Ok(resp) => {
                        let mut quotes = quotes.lock().unwrap();
                        match resp.message {
                            RithmicMessage::LastTrade(t) => {
                                if let Some(symbol) = &t.symbol {
                                    let quote = quotes.entry(symbol.clone()).or_insert_with(|| Quote {
                                        symbol: symbol.clone(),
                                        ..Default::default()
                                    });
                                    if t.trade_price.is_some() {
                                        quote.last = t.trade_price;
                                    }
                                    if t.trade_size.is_some() {
                                        quote.last_size = t.trade_size;
                                    }
                                    if let Some(v) = t.volume {
                                        quote.volume = Some(v as i64);
                                    }
                                    if let Some(time) = &t.ssboe {
                                        quote.updated_at = Some(format_ssboe(*time));
                                    }
                                }
                            }
                            RithmicMessage::BestBidOffer(bbo) => {
                                if let Some(symbol) = &bbo.symbol {
                                    let quote = quotes.entry(symbol.clone()).or_insert_with(|| Quote {
                                        symbol: symbol.clone(),
                                        ..Default::default()
                                    });
                                    // Only update fields that are present (don't overwrite with None)
                                    if bbo.bid_price.is_some() {
                                        quote.bid = bbo.bid_price;
                                    }
                                    if bbo.bid_size.is_some() {
                                        quote.bid_size = bbo.bid_size;
                                    }
                                    if bbo.ask_price.is_some() {
                                        quote.ask = bbo.ask_price;
                                    }
                                    if bbo.ask_size.is_some() {
                                        quote.ask_size = bbo.ask_size;
                                    }
                                    if let Some(time) = &bbo.ssboe {
                                        quote.updated_at = Some(format_ssboe(*time));
                                    }
                                }
                            }
                            RithmicMessage::ConnectionError => {
                                *status.lock().unwrap() = "Connection error - reconnecting...".to_string();
                            }
                            _ => {}
                        }
                    }
                    Err(_) => break,
                }
            }
        }
    }

    Ok(())
}

fn build_config() -> Result<RithmicConfig> {
    // Try to read from config file first
    let config_path = "config.toml";
    if let Ok(raw) = std::fs::read_to_string(config_path) {
        if let Ok(cfg) = toml::from_str::<toml::Value>(&raw) {
            if let Some(rithmic) = cfg.get("rithmic") {
                let env_str = rithmic
                    .get("env")
                    .and_then(|v| v.as_str())
                    .unwrap_or("live");
                let env = RithmicEnv::from_str(env_str).map_err(|e| anyhow!("{}", e))?;

                let user = rithmic
                    .get("user")
                    .and_then(|v| v.as_str())
                    .map(|s| s.to_string())
                    .or_else(|| env::var("RITHMIC_USER").ok())
                    .ok_or_else(|| anyhow!("missing rithmic.user"))?;
                let password = rithmic
                    .get("password")
                    .and_then(|v| v.as_str())
                    .map(|s| s.to_string())
                    .ok_or_else(|| anyhow!("missing rithmic.password"))?;
                let fcm_id = rithmic
                    .get("fcm_id")
                    .and_then(|v| v.as_str())
                    .map(|s| s.to_string())
                    .ok_or_else(|| anyhow!("missing rithmic.fcm_id"))?;
                let ib_id = rithmic
                    .get("ib_id")
                    .and_then(|v| v.as_str())
                    .map(|s| s.to_string())
                    .ok_or_else(|| anyhow!("missing rithmic.ib_id"))?;
                let system = rithmic
                    .get("system")
                    .and_then(|v| v.as_str())
                    .map(|s| s.to_string())
                    .unwrap_or_else(|| "Rithmic 01".to_string());

                // Get URLs based on environment
                let (default_url, default_beta) = match env {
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
                };
                let url = rithmic
                    .get("url")
                    .and_then(|v| v.as_str())
                    .map(|s| s.to_string())
                    .unwrap_or_else(|| default_url.to_string());
                let beta_url = rithmic
                    .get("alt_url")
                    .and_then(|v| v.as_str())
                    .map(|s| s.to_string())
                    .unwrap_or_else(|| default_beta.to_string());

                return RithmicConfig::builder(env)
                    .user(user)
                    .password(password)
                    .fcm_id(fcm_id)
                    .ib_id(ib_id)
                    .system_name(system)
                    .url(url)
                    .beta_url(beta_url)
                    .build()
                    .map_err(|e| anyhow!("{}", e));
            }
        }
    }

    // Fall back to environment
    let env = RithmicEnv::from_str(&env::var("RITHMIC_ENV").unwrap_or_else(|_| "live".to_string()))
        .map_err(|e| anyhow!("{}", e))?;
    RithmicConfig::from_env(env).map_err(|e| anyhow!("{}", e))
}

fn format_ssboe(ssboe: i32) -> String {
    // ssboe is seconds since beginning of epoch (unix timestamp)
    chrono::DateTime::from_timestamp(ssboe as i64, 0)
        .map(|dt| dt.format("%H:%M:%S").to_string())
        .unwrap_or_default()
}

fn run_tui(
    terminal: &mut Terminal<CrosstermBackend<io::Stdout>>,
    app: &mut App,
    sub_tx: mpsc::UnboundedSender<String>,
) -> Result<()> {
    loop {
        terminal.draw(|f| ui(f, app))?;

        if event::poll(Duration::from_millis(50))? {
            if let Event::Key(key) = event::read()? {
                if key.kind == KeyEventKind::Press {
                    if app.input_mode {
                        match key.code {
                            KeyCode::Enter => {
                                if !app.input_buffer.is_empty() {
                                    let symbol = app
                                        .input_buffer
                                        .drain(..)
                                        .collect::<String>()
                                        .to_uppercase();
                                    if app.add_symbol(symbol.clone()) {
                                        let _ = sub_tx.send(symbol);
                                    }
                                }
                                app.input_mode = false;
                            }
                            KeyCode::Esc => {
                                app.input_buffer.clear();
                                app.input_mode = false;
                            }
                            KeyCode::Char(c) => {
                                app.input_buffer.push(c);
                            }
                            KeyCode::Backspace => {
                                app.input_buffer.pop();
                            }
                            _ => {}
                        }
                    } else {
                        match key.code {
                            KeyCode::Char('q') => return Ok(()),
                            KeyCode::Char('a') => {
                                app.input_mode = true;
                                app.input_buffer.clear();
                            }
                            KeyCode::Up | KeyCode::Char('k') => {
                                if app.selected > 0 {
                                    app.selected -= 1;
                                }
                            }
                            KeyCode::Down | KeyCode::Char('j') => {
                                if app.selected < app.symbols.len().saturating_sub(1) {
                                    app.selected += 1;
                                }
                            }
                            KeyCode::Char('d') => {
                                // Remove selected symbol
                                if !app.symbols.is_empty() {
                                    let symbol = app.symbols.remove(app.selected);
                                    app.quotes.lock().unwrap().remove(&symbol);
                                    if app.selected >= app.symbols.len() && app.selected > 0 {
                                        app.selected -= 1;
                                    }
                                }
                            }
                            _ => {}
                        }
                    }
                }
            }
        }
    }
}

fn ui(f: &mut Frame, app: &App) {
    let chunks = Layout::default()
        .direction(Direction::Vertical)
        .constraints([
            Constraint::Length(3), // Header
            Constraint::Min(10),   // Quotes table
            Constraint::Length(3), // Footer
        ])
        .split(f.area());

    // Header
    let status = app.status.lock().unwrap().clone();
    let status_color = if status.contains("Connected") {
        Color::Green
    } else {
        Color::Yellow
    };
    let header = Paragraph::new(vec![Line::from(vec![
        Span::styled(
            "Market Data",
            Style::default()
                .fg(Color::Cyan)
                .add_modifier(Modifier::BOLD),
        ),
        Span::raw("  |  "),
        Span::styled(status, Style::default().fg(status_color)),
    ])])
    .block(Block::default().borders(Borders::ALL));
    f.render_widget(header, chunks[0]);

    // Quotes table
    let quotes = app.quotes.lock().unwrap();

    let header_row = Row::new(vec![
        "Symbol", "Bid", "BidSz", "Ask", "AskSz", "Last", "LstSz", "Chg", "Volume", "Time",
    ])
    .style(
        Style::default()
            .fg(Color::Yellow)
            .add_modifier(Modifier::BOLD),
    )
    .height(1);

    let rows: Vec<Row> = app
        .symbols
        .iter()
        .enumerate()
        .map(|(i, sym)| {
            let quote = quotes.get(sym).cloned().unwrap_or_default();

            let change = if let (Some(last), Some(close)) = (quote.last, quote.close) {
                Some(last - close)
            } else {
                quote.change
            };

            let change_str = change.map(|c| format!("{:+.2}", c)).unwrap_or_default();
            let change_style = match change {
                Some(c) if c > 0.0 => Style::default().fg(Color::Green),
                Some(c) if c < 0.0 => Style::default().fg(Color::Red),
                _ => Style::default(),
            };

            let row_style = if i == app.selected {
                Style::default().bg(Color::DarkGray)
            } else {
                Style::default()
            };

            Row::new(vec![
                Cell::from(sym.clone()),
                Cell::from(quote.bid.map(|p| format!("{:.2}", p)).unwrap_or_default())
                    .style(Style::default().fg(Color::Green)),
                Cell::from(quote.bid_size.map(|s| s.to_string()).unwrap_or_default()),
                Cell::from(quote.ask.map(|p| format!("{:.2}", p)).unwrap_or_default())
                    .style(Style::default().fg(Color::Red)),
                Cell::from(quote.ask_size.map(|s| s.to_string()).unwrap_or_default()),
                Cell::from(quote.last.map(|p| format!("{:.2}", p)).unwrap_or_default()).style(
                    Style::default()
                        .fg(Color::White)
                        .add_modifier(Modifier::BOLD),
                ),
                Cell::from(quote.last_size.map(|s| s.to_string()).unwrap_or_default()),
                Cell::from(change_str).style(change_style),
                Cell::from(quote.volume.map(|v| format!("{}", v)).unwrap_or_default()),
                Cell::from(quote.updated_at.clone().unwrap_or_default()),
            ])
            .style(row_style)
        })
        .collect();

    let table = Table::new(
        rows,
        [
            Constraint::Length(8),  // Symbol
            Constraint::Length(10), // Bid
            Constraint::Length(6),  // BidSz
            Constraint::Length(10), // Ask
            Constraint::Length(6),  // AskSz
            Constraint::Length(10), // Last
            Constraint::Length(6),  // LstSz
            Constraint::Length(8),  // Chg
            Constraint::Length(10), // Volume
            Constraint::Length(10), // Time
        ],
    )
    .header(header_row)
    .block(Block::default().borders(Borders::ALL).title("Quotes"));

    f.render_widget(table, chunks[1]);

    // Footer
    let footer_text = if app.input_mode {
        vec![
            Span::raw("Add symbol: "),
            Span::styled(&app.input_buffer, Style::default().fg(Color::Yellow)),
            Span::styled("█", Style::default().fg(Color::Yellow)),
            Span::raw("  "),
            Span::styled("Enter", Style::default().fg(Color::Green)),
            Span::raw(":confirm  "),
            Span::styled("Esc", Style::default().fg(Color::Red)),
            Span::raw(":cancel"),
        ]
    } else {
        vec![
            Span::styled("q", Style::default().fg(Color::Yellow)),
            Span::raw(":quit  "),
            Span::styled("a", Style::default().fg(Color::Yellow)),
            Span::raw(":add symbol  "),
            Span::styled("d", Style::default().fg(Color::Yellow)),
            Span::raw(":delete  "),
            Span::styled("↑↓", Style::default().fg(Color::Yellow)),
            Span::raw(":select"),
        ]
    };

    let footer =
        Paragraph::new(Line::from(footer_text)).block(Block::default().borders(Borders::ALL));
    f.render_widget(footer, chunks[2]);
}
