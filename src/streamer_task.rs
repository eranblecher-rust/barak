use crossbeam::channel::{Receiver, Sender};
use crate::market_event::MarketEvent;
use anyhow::Result;

pub struct StreamerTask {
    rx_a: Receiver<MarketEvent>,
    rx_b: Receiver<MarketEvent>,
}

impl StreamerTask {
    pub fn new(rx_a: Receiver<MarketEvent>, rx_b: Receiver<MarketEvent>) -> Self {
        Self { rx_a, rx_b }
    }

    pub fn run(&self, tx_engine: Sender<MarketEvent>) -> Result<()> {
        let mut next_a = self.rx_a.recv().ok();
        let mut next_b = self.rx_b.recv().ok();

        while next_a.is_some() || next_b.is_some() {
            match (&next_a, &next_b) {
                (Some(a), Some(b)) => {
                    if a.timestamp <= b.timestamp {
                        tx_engine.send(*a)?;
                        next_a = self.rx_a.recv().ok();
                    } else {
                        tx_engine.send(*b)?;
                        next_b = self.rx_b.recv().ok();
                    }
                }
                (Some(a), None) => {
                    tx_engine.send(*a)?;
                    next_a = self.rx_a.recv().ok();
                }
                (None, Some(b)) => {
                    tx_engine.send(*b)?;
                    next_b = self.rx_b.recv().ok();
                }
                _ => break,
            }
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::market_event::{Instrument, MarketEvent};
    use crossbeam::channel;

    fn create_event(ts: i64, inst: Instrument, price: f64) -> MarketEvent {
        MarketEvent {
            timestamp: ts,
            instrument: inst,
            bid: price,
            ask: price + 0.5,
        }
    }

    #[test]
    fn test_streamer_merges_unsorted_channels() -> Result<()> {
        let (tx_a, rx_a) = channel::unbounded();
        let (tx_b, rx_b) = channel::unbounded();
        let (tx_engine, rx_engine) = channel::unbounded();

        tx_a.send(create_event(10, Instrument::FutureA, 100.0))?;
        tx_b.send(create_event(8, Instrument::FutureB, 105.0))?;
        tx_a.send(create_event(30, Instrument::FutureA, 101.0))?;
        tx_b.send(create_event(15, Instrument::FutureB, 106.0))?;

        drop(tx_a);
        drop(tx_b);

        let streamer = StreamerTask::new(rx_a, rx_b);
        streamer.run(tx_engine)?;

        let results: Vec<MarketEvent> = rx_engine.try_iter().collect();

        assert_eq!(results.len(), 4);

        assert_eq!(results[0].timestamp, 8);
        assert!(matches!(results[0].instrument, Instrument::FutureB));

        assert_eq!(results[1].timestamp, 10);
        assert!(matches!(results[1].instrument, Instrument::FutureA));

        assert_eq!(results[2].timestamp, 15);
        assert!(matches!(results[2].instrument, Instrument::FutureB));

        assert_eq!(results[3].timestamp, 30);
        assert!(matches!(results[3].instrument, Instrument::FutureA));
        Ok(())
    }

    #[test]
    fn test_streamer_one_channel_exhausted_first() -> Result<()> {
        let (tx_a, rx_a) = channel::unbounded();
        let (tx_b, rx_b) = channel::unbounded();
        let (tx_engine, rx_engine) = channel::unbounded();

        tx_a.send(create_event(10, Instrument::FutureA, 100.0))?;
        drop(tx_a);

        tx_b.send(create_event(20, Instrument::FutureB, 200.0))?;
        tx_b.send(create_event(30, Instrument::FutureB, 201.0))?;
        drop(tx_b);

        let streamer = StreamerTask::new(rx_a, rx_b);
        streamer.run(tx_engine)?;

        let results: Vec<MarketEvent> = rx_engine.try_iter().collect();
        assert_eq!(results.len(), 3);
        assert_eq!(results[0].timestamp, 10);
        assert_eq!(results[1].timestamp, 20);
        assert_eq!(results[2].timestamp, 30);

        Ok(())
    }

    #[test]
    fn test_streamer_identical_timestamps() -> Result<()> {
        let (tx_a, rx_a) = channel::unbounded();
        let (tx_b, rx_b) = channel::unbounded();
        let (tx_engine, rx_engine) = channel::unbounded();

        let ts = 123456789;
        tx_a.send(create_event(ts, Instrument::FutureA, 100.0))?;
        tx_b.send(create_event(ts, Instrument::FutureB, 100.0))?;

        drop(tx_a);
        drop(tx_b);

        let streamer = StreamerTask::new(rx_a, rx_b);
        streamer.run(tx_engine)?;

        let results: Vec<MarketEvent> = rx_engine.try_iter().collect();
        assert_eq!(results.len(), 2);
        assert_eq!(results[0].timestamp, ts);
        assert_eq!(results[1].timestamp, ts);

        Ok(())
    }

    #[test]
    fn test_streamer_empty_channels() -> Result<()> {
        let (_, rx_a) = channel::unbounded::<MarketEvent>();
        let (_, rx_b) = channel::unbounded::<MarketEvent>();
        let (tx_engine, rx_engine) = channel::unbounded();

        let streamer = StreamerTask::new(rx_a, rx_b);
        streamer.run(tx_engine)?;

        let results: Vec<MarketEvent> = rx_engine.try_iter().collect();
        assert!(results.is_empty());

        Ok(())
    }
}
