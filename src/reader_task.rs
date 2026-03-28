use std::collections::HashMap;
use std::fs::File;
use anyhow::Context;
use csv::ReaderBuilder;
use crate::market_event::{Instrument, MarketEvent};
use crossbeam::channel;
pub struct ReaderTask {
    file_path: String,
    instrument_map: HashMap<String, Instrument>,
}

impl ReaderTask {
    pub fn new(file_path: &str) -> Self {
        let mut map = HashMap::new();
        map.insert("FutureA".to_string(), Instrument::FutureA);
        map.insert("FutureB".to_string(), Instrument::FutureB);

        Self {
            file_path: file_path.to_string(),
            instrument_map: map,
        }
    }

    pub fn run(&self, tx: channel::Sender<MarketEvent>) -> anyhow::Result<()> {
        let file = File::open(&self.file_path)
            .with_context(|| format!("Failed to open file at {}", self.file_path))?;

        let mut rdr = ReaderBuilder::new()
            .has_headers(true)
            .from_reader(file);

        let mut record = csv::StringRecord::new();

        while rdr.read_record(&mut record)? {
            let instrument = match self.instrument_map.get(&record[1]) {
                Some(inst) => *inst,
                None => continue,
            };

            let event = MarketEvent {
                timestamp: record[0].parse::<i64>()
                    .context("Invalid timestamp format")?,
                instrument,
                bid: record[4].parse::<f64>()
                    .context("Invalid bid price format")?,
                ask: record[5].parse::<f64>()
                    .context("Invalid ask price format")?,
            };

            if tx.send(event).is_err() {
                break;
            }
        }

        Ok(())
    }
}
