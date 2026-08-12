use anyhow::{Result, anyhow};
use crossterm::{
    event::{
        self, DisableMouseCapture, EnableMouseCapture, Event, KeyCode, KeyEventKind, KeyModifiers,
    },
    execute,
    terminal::{EnterAlternateScreen, LeaveAlternateScreen, disable_raw_mode, enable_raw_mode},
};
use ratatui::{
    Frame, Terminal,
    layout::{Alignment, Constraint, Direction, Layout, Rect},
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
use rusqlite::Connection;
use std::{
    collections::HashMap,
    io::{self, Write},
    net::TcpStream,
    path::PathBuf,
    str::FromStr,
    sync::{Arc, Mutex},
    thread,
    time::{Duration, Instant},
};
use tokio::sync::mpsc;

#[derive(Clone)]
struct Fill {
    account_id: String,
    symbol: String,
    side: String,
    qty: i32,
    price: f64,
    filled_at: i64,
}

#[derive(Clone, Default)]
struct Quote {
    bid: Option<f64>,
    ask: Option<f64>,
    last: Option<f64>,
}

#[derive(Clone, Default)]
struct AccountInfo {
    open_pnl: String,
    closed_pnl: String,
    net_pos: i32,
    buy_fills: i32,
    sell_fills: i32,
}

#[derive(Clone, Copy, PartialEq)]
enum InputField {
    Symbol,
    Qty,
    Price,
}

impl InputField {
    fn next(self) -> Self {
        match self {
            InputField::Symbol => InputField::Qty,
            InputField::Qty => InputField::Price,
            InputField::Price => InputField::Symbol,
        }
    }
}

struct App {
    fills: Arc<Mutex<Vec<Fill>>>,
    quotes: Arc<Mutex<HashMap<String, Quote>>>,
    accounts: Arc<Mutex<HashMap<String, AccountInfo>>>,
    market_status: Arc<Mutex<String>>,
    copier_status: Arc<Mutex<String>>,
    db_path: PathBuf,
    // Trade input
    symbol: String,
    qty: String,
    price: String,
    side: usize,       // 0=Buy, 1=Sell
    order_type: usize, // 0=Market, 1=Limit
    active_field: InputField,
    last_result: Option<String>,
    subscribe_tx: Option<mpsc::UnboundedSender<String>>,
    last_subscribed: String,
    scroll_offset: usize,
}

impl App {
    fn new(db_path: PathBuf) -> Self {
        Self {
            fills: Arc::new(Mutex::new(Vec::new())),
            quotes: Arc::new(Mutex::new(HashMap::new())),
            accounts: Arc::new(Mutex::new(HashMap::new())),
            market_status: Arc::new(Mutex::new("Connecting...".to_string())),
            copier_status: Arc::new(Mutex::new("Unknown".to_string())),
            db_path,
            symbol: "MES".to_string(),
            qty: "1".to_string(),
            price: String::new(),
            side: 0,
            order_type: 0,
            active_field: InputField::Symbol,
            last_result: None,
            subscribe_tx: None,
            last_subscribed: String::new(),
            scroll_offset: 0,
        }
    }

    fn load_fills(&self) -> Result<()> {
        let conn = Connection::open(&self.db_path)?;
        let mut stmt = conn.prepare(
            "SELECT account_id, symbol, COALESCE(side, '?'), qty, price, filled_at
             FROM fills ORDER BY filled_at DESC LIMIT 50",
        )?;

        let fills: Vec<Fill> = stmt
            .query_map([], |row| {
                Ok(Fill {
                    account_id: row.get(0)?,
                    symbol: row.get(1)?,
                    side: row.get(2)?,
                    qty: row.get(3)?,
                    price: row.get(4)?,
                    filled_at: row.get(5)?,
                })
            })?
            .filter_map(|r| r.ok())
            .collect();

        *self.fills.lock().unwrap() = fills;
        Ok(())
    }

    fn check_copier_status(&self) {
        let status = self.copier_status.clone();
        thread::spawn(move || {
            match TcpStream::connect_timeout(
                &"127.0.0.1:9001".parse().unwrap(),
                Duration::from_millis(500),
            ) {
                Ok(_) => *status.lock().unwrap() = "OK".to_string(),
                Err(_) => *status.lock().unwrap() = "OFF".to_string(),
            }
        });
    }

    fn send_command(&self, cmd: &str) {
        let cmd = cmd.to_string();
        thread::spawn(move || {
            if let Ok(mut stream) = TcpStream::connect_timeout(
                &"127.0.0.1:9001".parse().unwrap(),
                Duration::from_secs(2),
            ) {
                let _ = writeln!(stream, "{}", cmd);
            }
        });
    }

    fn subscribe_symbol(&mut self, symbol: &str) {
        let rithmic_symbol = to_rithmic_symbol(symbol);
        if rithmic_symbol != self.last_subscribed {
            if let Some(tx) = &self.subscribe_tx {
                let _ = tx.send(rithmic_symbol.clone());
                self.last_subscribed = rithmic_symbol;
            }
        }
    }

    fn submit_trade(&mut self) {
        let symbol = self.symbol.trim().to_uppercase();
        if symbol.is_empty() {
            self.last_result = Some("Error: Symbol required".to_string());
            return;
        }

        let qty: i32 = match self.qty.parse() {
            Ok(q) if q > 0 => q,
            _ => {
                self.last_result = Some("Error: Invalid qty".to_string());
                return;
            }
        };

        let side = if self.side == 0 { "buy" } else { "sell" };
        let order_type = if self.order_type == 0 {
            "market"
        } else {
            "limit"
        };

        let order = if order_type == "limit" {
            let price: f64 = match self.price.parse() {
                Ok(p) if p > 0.0 => p,
                _ => {
                    self.last_result = Some("Error: Invalid price".to_string());
                    return;
                }
            };
            serde_json::json!({
                "action": "new",
                "symbol": symbol,
                "exchange": "CME",
                "side": side,
                "qty": qty,
                "order_type": order_type,
                "price": price,
                "tif": "day"
            })
        } else {
            serde_json::json!({
                "action": "new",
                "symbol": symbol,
                "exchange": "CME",
                "side": side,
                "qty": qty,
                "order_type": order_type,
                "tif": "day"
            })
        };

        self.last_result = Some(format!(
            "{} {} {} @ {}",
            side.to_uppercase(),
            qty,
            symbol,
            if self.order_type == 0 {
                "MKT".to_string()
            } else {
                self.price.clone()
            }
        ));
        self.send_command(&order.to_string());
    }

    fn flatten_all(&mut self) {
        self.send_command(r#"{"action":"flatten"}"#);
        self.last_result = Some("FLATTEN ALL".to_string());
    }
}

fn to_rithmic_symbol(symbol: &str) -> String {
    let symbol = symbol.to_uppercase();
    if symbol.len() >= 4 {
        let last = symbol.chars().last().unwrap();
        let second_last = symbol.chars().nth(symbol.len() - 2).unwrap();
        if last.is_ascii_digit() && "FGHJKMNQUVXZ".contains(second_last) {
            return symbol;
        }
    }
    format!("{}H6", symbol)
}

fn main() -> Result<()> {
    let db_path = PathBuf::from("spool.db");
    let mut app = App::new(db_path);

    let quotes = app.quotes.clone();
    let accounts = app.accounts.clone();
    let market_status = app.market_status.clone();
    let (subscribe_tx, subscribe_rx) = mpsc::unbounded_channel::<String>();
    app.subscribe_tx = Some(subscribe_tx);

    thread::spawn(move || {
        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(async {
            if let Err(e) =
                run_market_data(quotes, accounts, market_status.clone(), subscribe_rx).await
            {
                *market_status.lock().unwrap() = format!("Err: {}", e);
            }
        });
    });

    enable_raw_mode()?;
    let mut stdout = io::stdout();
    execute!(stdout, EnterAlternateScreen, EnableMouseCapture)?;
    let backend = CrosstermBackend::new(stdout);
    let mut terminal = Terminal::new(backend)?;

    let result = run_app(&mut terminal, &mut app);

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
    accounts: Arc<Mutex<HashMap<String, AccountInfo>>>,
    status: Arc<Mutex<String>>,
    mut subscribe_rx: mpsc::UnboundedReceiver<String>,
) -> Result<()> {
    let config = build_rithmic_config()?;

    // Connect ticker plant
    let ticker_plant = RithmicTickerPlant::connect(&config, ConnectStrategy::Retry)
        .await
        .map_err(|e| anyhow!("ticker connect: {}", e))?;
    let mut ticker_handle = ticker_plant.get_handle();
    ticker_handle
        .login()
        .await
        .map_err(|e| anyhow!("ticker login: {}", e))?;

    // Subscribe defaults
    for sym in ["MESH6", "ESH6", "NQH6"] {
        let _ = ticker_handle.subscribe(sym, "CME").await;
        quotes
            .lock()
            .unwrap()
            .insert(sym.to_string(), Quote::default());
    }

    // Skip PnL plant - has protobuf decode bug
    let pnl_handle: Option<rithmic_rs::plants::pnl_plant::RithmicPnlPlantHandle> = None;

    *status.lock().unwrap() = "Live".to_string();

    loop {
        tokio::select! {
            Some(symbol) = subscribe_rx.recv() => {
                if !quotes.lock().unwrap().contains_key(&symbol) {
                    let _ = ticker_handle.subscribe(&symbol, "CME").await;
                    quotes.lock().unwrap().insert(symbol, Quote::default());
                }
            }
            result = ticker_handle.subscription_receiver.recv() => {
                match result {
                    Ok(resp) => {
                        let mut quotes = quotes.lock().unwrap();
                        match resp.message {
                            RithmicMessage::LastTrade(t) => {
                                if let Some(symbol) = &t.symbol {
                                    let quote = quotes.entry(symbol.clone()).or_default();
                                    if t.trade_price.is_some() { quote.last = t.trade_price; }
                                }
                            }
                            RithmicMessage::BestBidOffer(bbo) => {
                                if let Some(symbol) = &bbo.symbol {
                                    let quote = quotes.entry(symbol.clone()).or_default();
                                    if bbo.bid_price.is_some() { quote.bid = bbo.bid_price; }
                                    if bbo.ask_price.is_some() { quote.ask = bbo.ask_price; }
                                }
                            }
                            _ => {}
                        }
                    }
                    Err(_) => break,
                }
            }
            // PnL plant disabled due to protobuf decode bug
            _ = std::future::pending::<()>(), if pnl_handle.is_some() => {}
        }
    }
    Ok(())
}

fn build_rithmic_config() -> Result<RithmicConfig> {
    let raw = std::fs::read_to_string("config.toml")?;
    let cfg: toml::Value = toml::from_str(&raw)?;
    let rithmic = cfg.get("rithmic").ok_or(anyhow!("no [rithmic]"))?;

    let env_str = rithmic
        .get("env")
        .and_then(|v| v.as_str())
        .unwrap_or("live");
    let env = RithmicEnv::from_str(env_str).map_err(|e| anyhow!("{}", e))?;

    let user = rithmic
        .get("user")
        .and_then(|v| v.as_str())
        .map(|s| s.to_string())
        .ok_or(anyhow!("no user"))?;
    let password = rithmic
        .get("password")
        .and_then(|v| v.as_str())
        .map(|s| s.to_string())
        .ok_or(anyhow!("no password"))?;
    let fcm_id = rithmic
        .get("fcm_id")
        .and_then(|v| v.as_str())
        .map(|s| s.to_string())
        .ok_or(anyhow!("no fcm_id"))?;
    let ib_id = rithmic
        .get("ib_id")
        .and_then(|v| v.as_str())
        .map(|s| s.to_string())
        .ok_or(anyhow!("no ib_id"))?;
    let system = rithmic
        .get("system")
        .and_then(|v| v.as_str())
        .map(|s| s.to_string())
        .unwrap_or_else(|| "Rithmic 01".to_string());

    let (url, beta) = match env {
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

    RithmicConfig::builder(env)
        .user(user)
        .password(password)
        .fcm_id(fcm_id)
        .ib_id(ib_id)
        .system_name(system)
        .url(url.to_string())
        .beta_url(beta.to_string())
        .build()
        .map_err(|e| anyhow!("{}", e))
}

fn run_app(terminal: &mut Terminal<CrosstermBackend<io::Stdout>>, app: &mut App) -> Result<()> {
    let mut last_refresh = Instant::now();

    loop {
        if last_refresh.elapsed() > Duration::from_secs(1) {
            let _ = app.load_fills();
            app.check_copier_status();
            last_refresh = Instant::now();
        }

        app.subscribe_symbol(&app.symbol.clone());
        terminal.draw(|f| ui(f, app))?;

        if event::poll(Duration::from_millis(50))? {
            if let Event::Key(key) = event::read()? {
                if key.kind == KeyEventKind::Press {
                    if key.modifiers.contains(KeyModifiers::CONTROL)
                        && key.code == KeyCode::Char('q')
                    {
                        return Ok(());
                    }

                    match key.code {
                        KeyCode::Char('q')
                            if !matches!(
                                app.active_field,
                                InputField::Symbol | InputField::Qty | InputField::Price
                            ) =>
                        {
                            return Ok(());
                        }
                        KeyCode::Tab => app.active_field = app.active_field.next(),
                        KeyCode::Enter => app.submit_trade(),
                        KeyCode::Char('b') if key.modifiers.contains(KeyModifiers::CONTROL) => {
                            app.side = 0
                        }
                        KeyCode::Char('s') if key.modifiers.contains(KeyModifiers::CONTROL) => {
                            app.side = 1
                        }
                        KeyCode::Char('m') if key.modifiers.contains(KeyModifiers::CONTROL) => {
                            app.order_type = 0
                        }
                        KeyCode::Char('l') if key.modifiers.contains(KeyModifiers::CONTROL) => {
                            app.order_type = 1
                        }
                        KeyCode::Char('f') if key.modifiers.contains(KeyModifiers::CONTROL) => {
                            app.flatten_all()
                        }
                        KeyCode::Up => {
                            if app.scroll_offset > 0 {
                                app.scroll_offset -= 1;
                            }
                        }
                        KeyCode::Down => app.scroll_offset += 1,
                        KeyCode::Char(c) => match app.active_field {
                            InputField::Symbol => app.symbol.push(c.to_ascii_uppercase()),
                            InputField::Qty if c.is_ascii_digit() => app.qty.push(c),
                            InputField::Price if c.is_ascii_digit() || c == '.' => {
                                app.price.push(c)
                            }
                            _ => {}
                        },
                        KeyCode::Backspace => match app.active_field {
                            InputField::Symbol => {
                                app.symbol.pop();
                            }
                            InputField::Qty => {
                                app.qty.pop();
                            }
                            InputField::Price => {
                                app.price.pop();
                            }
                        },
                        _ => {}
                    }
                }
            }
        }
    }
}

fn ui(f: &mut Frame, app: &App) {
    let main = Layout::default()
        .direction(Direction::Vertical)
        .constraints([
            Constraint::Length(3), // Header + quotes
            Constraint::Length(7), // Trade entry
            Constraint::Length(8), // Accounts
            Constraint::Min(5),    // Fills
        ])
        .split(f.area());

    render_header(f, app, main[0]);
    render_trade_entry(f, app, main[1]);
    render_accounts(f, app, main[2]);
    render_fills(f, app, main[3]);
}

fn render_header(f: &mut Frame, app: &App, area: Rect) {
    let quotes = app.quotes.lock().unwrap();
    let copier = app.copier_status.lock().unwrap().clone();
    let market = app.market_status.lock().unwrap().clone();

    let copier_color = if copier == "OK" {
        Color::Green
    } else {
        Color::Red
    };
    let market_color = if market == "Live" {
        Color::Green
    } else {
        Color::Yellow
    };

    let mut spans = vec![
        Span::styled("Copier:", Style::default().fg(Color::White)),
        Span::styled(format!("{} ", copier), Style::default().fg(copier_color)),
        Span::styled("Mkt:", Style::default().fg(Color::White)),
        Span::styled(format!("{}", market), Style::default().fg(market_color)),
        Span::raw("  │  "),
    ];

    for sym in ["MESH6", "ESH6", "NQH6"] {
        let label = sym.replace("H6", "");
        spans.push(Span::styled(
            format!("{}:", label),
            Style::default().fg(Color::Cyan),
        ));
        if let Some(q) = quotes.get(sym) {
            if let (Some(bid), Some(ask)) = (q.bid, q.ask) {
                spans.push(Span::styled(
                    format!("{:.2}", bid),
                    Style::default().fg(Color::Green),
                ));
                spans.push(Span::raw("/"));
                spans.push(Span::styled(
                    format!("{:.2}", ask),
                    Style::default().fg(Color::Red),
                ));
            } else {
                spans.push(Span::raw("--"));
            }
            if let Some(last) = q.last {
                spans.push(Span::styled(
                    format!(" {:.2}", last),
                    Style::default()
                        .fg(Color::White)
                        .add_modifier(Modifier::BOLD),
                ));
            }
        } else {
            spans.push(Span::raw("--"));
        }
        spans.push(Span::raw("  "));
    }

    let header = Paragraph::new(Line::from(spans)).block(
        Block::default()
            .borders(Borders::ALL)
            .title("Rithmic Trade Copier"),
    );
    f.render_widget(header, area);
}

fn render_trade_entry(f: &mut Frame, app: &App, area: Rect) {
    let chunks = Layout::default()
        .direction(Direction::Horizontal)
        .constraints([
            Constraint::Length(15), // Symbol
            Constraint::Length(10), // Qty
            Constraint::Length(12), // Price
            Constraint::Length(12), // Side
            Constraint::Length(12), // Type
            Constraint::Min(20),    // Result + help
        ])
        .split(area);

    // Symbol
    let sym_style = if app.active_field == InputField::Symbol {
        Style::default()
            .fg(Color::Yellow)
            .add_modifier(Modifier::BOLD)
    } else {
        Style::default()
    };
    let cursor = if app.active_field == InputField::Symbol {
        "█"
    } else {
        ""
    };
    let sym = Paragraph::new(format!("{}{}", app.symbol, cursor))
        .style(sym_style)
        .block(
            Block::default()
                .borders(Borders::ALL)
                .title("Symbol")
                .border_style(if app.active_field == InputField::Symbol {
                    Style::default().fg(Color::Yellow)
                } else {
                    Style::default()
                }),
        );
    f.render_widget(sym, chunks[0]);

    // Qty
    let qty_style = if app.active_field == InputField::Qty {
        Style::default()
            .fg(Color::Yellow)
            .add_modifier(Modifier::BOLD)
    } else {
        Style::default()
    };
    let cursor = if app.active_field == InputField::Qty {
        "█"
    } else {
        ""
    };
    let qty = Paragraph::new(format!("{}{}", app.qty, cursor))
        .style(qty_style)
        .block(
            Block::default()
                .borders(Borders::ALL)
                .title("Qty")
                .border_style(if app.active_field == InputField::Qty {
                    Style::default().fg(Color::Yellow)
                } else {
                    Style::default()
                }),
        );
    f.render_widget(qty, chunks[1]);

    // Price
    let price_style = if app.active_field == InputField::Price {
        Style::default()
            .fg(Color::Yellow)
            .add_modifier(Modifier::BOLD)
    } else {
        Style::default()
    };
    let cursor = if app.active_field == InputField::Price {
        "█"
    } else {
        ""
    };
    let price_text = if app.order_type == 0 {
        "MKT".to_string()
    } else {
        format!("{}{}", app.price, cursor)
    };
    let price = Paragraph::new(price_text).style(price_style).block(
        Block::default()
            .borders(Borders::ALL)
            .title("Price")
            .border_style(if app.active_field == InputField::Price {
                Style::default().fg(Color::Yellow)
            } else {
                Style::default()
            }),
    );
    f.render_widget(price, chunks[2]);

    // Side
    let side_text = if app.side == 0 { "BUY" } else { "SELL" };
    let side_color = if app.side == 0 {
        Color::Green
    } else {
        Color::Red
    };
    let side = Paragraph::new(side_text)
        .style(Style::default().fg(side_color).add_modifier(Modifier::BOLD))
        .block(Block::default().borders(Borders::ALL).title("^B/^S"));
    f.render_widget(side, chunks[3]);

    // Type
    let type_text = if app.order_type == 0 {
        "MARKET"
    } else {
        "LIMIT"
    };
    let otype = Paragraph::new(type_text)
        .style(Style::default().add_modifier(Modifier::BOLD))
        .block(Block::default().borders(Borders::ALL).title("^M/^L"));
    f.render_widget(otype, chunks[4]);

    // Result + help
    let result_text = app
        .last_result
        .clone()
        .unwrap_or_else(|| "Tab:field Enter:send ^F:flatten".to_string());
    let result_color = if result_text.starts_with("Error") {
        Color::Red
    } else {
        Color::White
    };
    let result = Paragraph::new(result_text)
        .style(Style::default().fg(result_color))
        .block(Block::default().borders(Borders::ALL).title("Result"));
    f.render_widget(result, chunks[5]);
}

fn render_accounts(f: &mut Frame, app: &App, area: Rect) {
    let fills = app.fills.lock().unwrap();
    let pnl_accounts = app.accounts.lock().unwrap();

    let acct_ids = ["G001", "G002", "G003", "G004"];
    let mut rows: Vec<Row> = Vec::new();

    for acct in acct_ids {
        let full_acct = acct.to_string();
        let acct_fills: Vec<&Fill> = fills.iter().filter(|f| f.account_id == full_acct).collect();

        let buy_qty: i32 = acct_fills
            .iter()
            .filter(|f| f.side.to_lowercase() == "buy")
            .map(|f| f.qty)
            .sum();
        let sell_qty: i32 = acct_fills
            .iter()
            .filter(|f| f.side.to_lowercase() == "sell")
            .map(|f| f.qty)
            .sum();
        let net_pos = buy_qty - sell_qty;

        // Try to get PnL from Rithmic
        let (open_pnl, closed_pnl) = if let Some(info) = pnl_accounts.get(&full_acct) {
            (info.open_pnl.clone(), info.closed_pnl.clone())
        } else {
            ("--".to_string(), "--".to_string())
        };

        let pos_style = if net_pos > 0 {
            Style::default().fg(Color::Green)
        } else if net_pos < 0 {
            Style::default().fg(Color::Red)
        } else {
            Style::default()
        };

        rows.push(Row::new(vec![
            Cell::from(acct),
            Cell::from(net_pos.to_string()).style(pos_style),
            Cell::from(buy_qty.to_string()).style(Style::default().fg(Color::Green)),
            Cell::from(sell_qty.to_string()).style(Style::default().fg(Color::Red)),
            Cell::from(open_pnl),
            Cell::from(closed_pnl),
        ]));
    }

    let header = Row::new(vec!["Acct", "Pos", "Buys", "Sells", "OpenPnL", "ClosedPnL"]).style(
        Style::default()
            .fg(Color::Yellow)
            .add_modifier(Modifier::BOLD),
    );

    let table = Table::new(
        rows,
        [
            Constraint::Length(6),
            Constraint::Length(5),
            Constraint::Length(6),
            Constraint::Length(6),
            Constraint::Length(12),
            Constraint::Length(12),
        ],
    )
    .header(header)
    .block(Block::default().borders(Borders::ALL).title("Accounts"));

    f.render_widget(table, area);
}

fn render_fills(f: &mut Frame, app: &App, area: Rect) {
    let fills = app.fills.lock().unwrap();

    let header = Row::new(vec!["Time", "Acct", "Sym", "Side", "Qty", "Price"]).style(
        Style::default()
            .fg(Color::Yellow)
            .add_modifier(Modifier::BOLD),
    );

    let rows: Vec<Row> = fills
        .iter()
        .skip(app.scroll_offset)
        .take(20)
        .map(|fill| {
            let time = chrono::DateTime::from_timestamp(fill.filled_at, 0)
                .map(|dt| dt.format("%H:%M:%S").to_string())
                .unwrap_or_default();

            let side_style = if fill.side.to_lowercase() == "buy" {
                Style::default().fg(Color::Green)
            } else {
                Style::default().fg(Color::Red)
            };

            Row::new(vec![
                Cell::from(time),
                Cell::from(fill.account_id.clone()),
                Cell::from(fill.symbol.clone()),
                Cell::from(fill.side.clone()).style(side_style),
                Cell::from(fill.qty.to_string()),
                Cell::from(format!("{:.2}", fill.price)),
            ])
        })
        .collect();

    let table = Table::new(
        rows,
        [
            Constraint::Length(10),
            Constraint::Length(6),
            Constraint::Length(8),
            Constraint::Length(5),
            Constraint::Length(4),
            Constraint::Length(10),
        ],
    )
    .header(header)
    .block(
        Block::default()
            .borders(Borders::ALL)
            .title(format!("Fills ({}) ↑↓:scroll", fills.len())),
    );

    f.render_widget(table, area);
}
