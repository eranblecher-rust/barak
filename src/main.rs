mod market_event;
mod reader_task;
mod streamer_task;
mod engine_task;
mod logger_task;
mod settings;

use std::fs;
use crossbeam::channel;
use anyhow::{Result, Context};
use tracing::{info, error, Level};
use crate::market_event::MarketEvent;
use crate::reader_task::ReaderTask;
use crate::streamer_task::StreamerTask;
use crate::engine_task::EngineTask;
use crate::logger_task::{LoggerTask, LogMessage};
use crate::settings::Settings;

fn main() -> Result<()> {
    tracing_subscriber::fmt()
         .with_max_level(Level::INFO)
         .init();

    info!("Initializing Arbitrage Simulation Engine");

    let settings_str = fs::read_to_string("settings.json")
        .context("Failed to read settings.json")?;
    let settings: Settings = serde_json::from_str(&settings_str)?;

    let file_a = "resources/arbitrageFutureAData.csv";
    let file_b = "resources/arbitrageFutureBData.csv";

    let (tx_a, rx_a) = channel::bounded::<MarketEvent>(10000);
    let (tx_b, rx_b) = channel::bounded::<MarketEvent>(10000);
    let (tx_engine, rx_engine) = channel::bounded::<MarketEvent>(10000);
    let (tx_log, rx_log) = channel::unbounded::<LogMessage>();

    crossbeam::scope(|scope| {
        scope.spawn(|_| {
            let mut logger = LoggerTask::new(rx_log, "simulation_results.json");
            if let Err(e) = logger.run() {
                error!(error = %e, "Logger Task failed");
            }
        });

        scope.spawn(|_| {
            let reader = ReaderTask::new(file_a);
            if let Err(e) = reader.run(tx_a) {
                error!(file = file_a, error = %e, "Reader A failed");
            }
        });

        scope.spawn(|_| {
            let reader = ReaderTask::new(file_b);
            if let Err(e) = reader.run(tx_b) {
                error!(file = file_b, error = %e, "Reader B failed");
            }
        });

        scope.spawn(|_| {
            let streamer = StreamerTask::new(rx_a, rx_b);
            if let Err(e) = streamer.run(tx_engine) {
                error!(error = %e, "Streamer failed");
            }
        });

        scope.spawn(|_| {
            let mut engine = EngineTask::new(rx_engine, tx_log, settings.x, settings.y, settings.z);
            engine.run();
            info!("Engine finished processing all events");
        });

    }).map_err(|e| anyhow::anyhow!("Global scope panicked: {:?}", e))?;

    info!("Simulation completed successfully");
    Ok(())
}