use anyhow::{Result, anyhow};
use rithmic_rs::{
    ConnectStrategy,
    config::{RithmicConfig, RithmicEnv},
    plants::ticker_plant::RithmicTickerPlant,
    rti::messages::RithmicMessage,
    ws::RithmicStream,
};
use std::str::FromStr;

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_max_level(tracing::Level::INFO)
        .init();

    // Read config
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
        .ok_or(anyhow!("no user"))?;
    let password = rithmic
        .get("password")
        .and_then(|v| v.as_str())
        .ok_or(anyhow!("no password"))?;
    let fcm_id = rithmic
        .get("fcm_id")
        .and_then(|v| v.as_str())
        .ok_or(anyhow!("no fcm_id"))?;
    let ib_id = rithmic
        .get("ib_id")
        .and_then(|v| v.as_str())
        .ok_or(anyhow!("no ib_id"))?;
    let system = rithmic
        .get("system")
        .and_then(|v| v.as_str())
        .unwrap_or("Rithmic 01");

    // Get URLs based on environment
    let (url, beta_url) = match env {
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

    println!(
        "Building config: env={:?} user={} system={} url={}",
        env, user, system, url
    );

    let config = RithmicConfig::builder(env)
        .user(user.to_string())
        .password(password.to_string())
        .fcm_id(fcm_id.to_string())
        .ib_id(ib_id.to_string())
        .system_name(system.to_string())
        .url(url.to_string())
        .beta_url(beta_url.to_string())
        .build()
        .map_err(|e| anyhow!("{}", e))?;

    println!("Connecting to ticker plant...");
    let ticker_plant = RithmicTickerPlant::connect(&config, ConnectStrategy::Simple)
        .await
        .map_err(|e| anyhow!("connect: {}", e))?;

    println!("Connected! Getting handle...");
    let mut handle = ticker_plant.get_handle();

    println!("Logging in...");
    let resp = handle.login().await.map_err(|e| anyhow!("login: {}", e))?;
    println!("Login response: {:?}", resp);

    println!("Subscribing to MESH6...");
    let resp = handle.subscribe("MESH6", "CME").await;
    println!("Subscribe response: {:?}", resp);

    println!("Waiting for market data (20 seconds)...");
    for _ in 0..20 {
        match tokio::time::timeout(
            std::time::Duration::from_secs(1),
            handle.subscription_receiver.recv(),
        )
        .await
        {
            Ok(Ok(resp)) => match &resp.message {
                RithmicMessage::LastTrade(t) => {
                    println!("TRADE: {:?} @ {:?}", t.symbol, t.trade_price);
                }
                RithmicMessage::BestBidOffer(bbo) => {
                    println!(
                        "BBO: {:?} bid={:?} ask={:?}",
                        bbo.symbol, bbo.bid_price, bbo.ask_price
                    );
                }
                other => {
                    println!("MSG: {:?}", other);
                }
            },
            Ok(Err(e)) => println!("Recv error: {}", e),
            Err(_) => println!("."),
        }
    }

    println!("Done!");
    Ok(())
}
