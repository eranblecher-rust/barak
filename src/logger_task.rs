use std::fs::File;
use std::io::BufWriter;
use crossbeam::channel::Receiver;
use serde::Serialize;
use anyhow::{Context, Result};

#[derive(Serialize, Debug, Clone)]
pub struct TradeLog {
    pub timestamp: i64,
    pub side: String,
    pub price: f64,
    pub inventory_after: i32,
    pub total_pnl_at_trade: f64,
}

#[derive(Serialize, Debug, Clone)]
pub struct FinalSummary {
    pub total_lots: u32,
    pub final_pnl: f64,
    pub best_pnl: f64,
    pub worst_pnl: f64,
    pub max_exposure: i32,
}

#[derive(Serialize, Debug)]
pub struct SimulationResult {
    pub summary: Option<FinalSummary>,
    pub trades: Vec<TradeLog>,
}

pub enum LogMessage {
    Trade(TradeLog),
    Finished(FinalSummary),
}

pub struct LoggerTask {
    rx_log: Receiver<LogMessage>,
    logs: Vec<TradeLog>,
    summary: Option<FinalSummary>,
    output_path: String,
}

impl LoggerTask {
    pub fn new(rx_log: Receiver<LogMessage>, output_path: &str) -> Self {
        Self {
            rx_log,
            logs: Vec::new(),
            summary: None,
            output_path: output_path.to_string(),
        }
    }

    pub fn run(&mut self) -> Result<()> {
        while let Ok(msg) = self.rx_log.recv() {
            match msg {
                LogMessage::Trade(trade) => {
                    self.logs.push(trade);
                }
                LogMessage::Finished(summary) => {
                    self.summary = Some(summary);
                }
            }
        }

        self.flush_to_json()?;
        Ok(())
    }

    fn flush_to_json(&self) -> Result<()> {
        let result = SimulationResult {
            summary: self.summary.clone(),
            trades: self.logs.clone(),
        };

        let file = File::create(&self.output_path)
            .with_context(|| format!("Failed to create result file at {}", self.output_path))?;

        let writer = BufWriter::new(file);

        serde_json::to_writer_pretty(writer, &result)
            .context("Failed to serialize simulation result to JSON")?;

        Ok(())
    }
}
