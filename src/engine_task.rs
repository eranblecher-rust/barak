use std::time::Duration;
use crate::market_event::{MarketEvent, Instrument, Side};
use crate::logger_task::{LogMessage, TradeLog, FinalSummary};
use crossbeam::channel::{Receiver, Sender};

const MAX_STALENESS_MS: Duration = Duration::from_millis(500);

pub struct EngineTask {
    rx_engine: Receiver<MarketEvent>,
    tx_log: Sender<LogMessage>,
    last_a: Option<MarketEvent>,
    last_b: Option<MarketEvent>,
    inventory: i32,
    realized_pnl: f64,
    max_pnl: f64,
    min_pnl: f64,
    total_trades: u32,
    max_exposure_observed: i32,
    stopped: bool,
    x_threshold: f64,
    y_limit: i32,
    z_stop_loss: f64,
}

impl EngineTask {
    pub fn new(rx_engine: Receiver<MarketEvent>, tx_log: Sender<LogMessage>, x: f64, y: i32, z: f64) -> Self {
        Self {
            rx_engine,
            tx_log,
            last_a: None,
            last_b: None,
            inventory: 0,
            realized_pnl: 0.0,
            max_pnl: f64::NEG_INFINITY,
            min_pnl: f64::INFINITY,
            total_trades: 0,
            max_exposure_observed: 0,
            stopped: false,
            x_threshold: x,
            y_limit: y,
            z_stop_loss: z,
        }
    }

    pub fn run(&mut self) {
        while let Ok(event) = self.rx_engine.recv() {
            if self.stopped {
                continue;
            }

            match event.instrument {
                Instrument::FutureA => self.last_a = Some(event),
                Instrument::FutureB => self.last_b = Some(event),
            };

            if let (Some(a), Some(b)) = (self.last_a, self.last_b) {
                let diff = (a.timestamp - b.timestamp).abs();

                if diff > MAX_STALENESS_MS.as_millis() as i64 {
                    if self.inventory != 0 {
                        self.flatten_position(b);
                    }

                    if a.timestamp < b.timestamp {
                        self.last_a = None;
                    } else {
                        self.last_b = None;
                    }
                    continue;
                } else if event.instrument == Instrument::FutureB {
                    let current_pnl = self.calculate_total_pnl_mid(b);
                    self.update_stats(current_pnl);

                    if current_pnl < self.z_stop_loss {
                        self.emergency_exit(b);
                    } else {
                        self.check_for_trades(a, b);
                    }
                }
            }
        }

        self.finish();
    }

    pub fn calculate_total_pnl_mid(&self, b: MarketEvent) -> f64 {
        self.realized_pnl + (self.inventory as f64 * b.mid())
    }

    fn update_stats(&mut self, pnl: f64) {
        if pnl > self.max_pnl { self.max_pnl = pnl; }
        if pnl < self.min_pnl { self.min_pnl = pnl; }
    }

    fn check_for_trades(&mut self, a: MarketEvent, b: MarketEvent) {
        let p_ref = a.mid();
        if b.bid >= p_ref + self.x_threshold && self.inventory > -self.y_limit {
            self.execute_trade(b.bid, Side::Sell, b.timestamp);
        } else if b.ask <= p_ref - self.x_threshold && self.inventory < self.y_limit {
            self.execute_trade(b.ask, Side::Buy, b.timestamp);
        }
    }

    fn execute_trade(&mut self, price: f64, side: Side, ts: i64) {
        if let Some(b) = self.last_b {
            match side {
                Side::Buy => self.realized_pnl -= price,
                Side::Sell => self.realized_pnl += price,
            }
            self.inventory += side.as_multiplier();
            self.total_trades += 1;
            self.max_exposure_observed = self.max_exposure_observed.max(self.inventory.abs());

            let pnl = self.calculate_total_pnl_mid(b);
            self.update_stats(pnl);

            let _ = self.tx_log.send(LogMessage::Trade(TradeLog {
                timestamp: ts,
                side: format!("{:?}", side), // It is possible to avoid heap allocation here
                price,
                inventory_after: self.inventory,
                total_pnl_at_trade: pnl,
            }));
        }
    }

    fn flatten_position(&mut self, b: MarketEvent) {
        let price = b.mid();
        self.realized_pnl += self.inventory as f64 * price;
        self.inventory = 0;
        self.update_stats(self.realized_pnl);

        let _ = self.tx_log.send(LogMessage::Trade(TradeLog {
            timestamp: b.timestamp,
            side: "Flatten".to_string(),
            price,
            inventory_after: 0,
            total_pnl_at_trade: self.realized_pnl,
        }));
    }

    fn emergency_exit(&mut self, b: MarketEvent) {
        self.flatten_position(b);
        self.stopped = true;
    }

    fn finish(&mut self) {
        if let (true, Some(b)) = (self.inventory != 0, self.last_b) {
            self.flatten_position(b);
        }

        if self.max_pnl == f64::NEG_INFINITY { self.max_pnl = 0.0; }
        if self.min_pnl == f64::INFINITY { self.min_pnl = 0.0; }

        let _ = self.tx_log.send(LogMessage::Finished(FinalSummary {
            total_lots: self.total_trades,
            final_pnl: self.realized_pnl,
            best_pnl: self.max_pnl,
            worst_pnl: self.min_pnl,
            max_exposure: self.max_exposure_observed,
        }));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::market_event::{Instrument, MarketEvent};
    use crate::logger_task::LogMessage;
    use crossbeam::channel;
    use std::sync::{Arc, Barrier};

    fn mock_ev(ts: i64, inst: Instrument, bid: f64, ask: f64) -> MarketEvent {
        MarketEvent { timestamp: ts, instrument: inst, bid, ask }
    }

    #[test]
    fn test_staleness_flattening_and_resume() {
        let (tx_eng, rx_eng) = channel::unbounded();
        let (tx_log, rx_log) = channel::unbounded();
        let mut engine = EngineTask::new(rx_eng, tx_log, 0.1, 5, -100.0);

        let barrier = Arc::new(Barrier::new(2));
        let b = Arc::clone(&barrier);

        let handle = std::thread::spawn(move || {
            for _ in 0..2 {
                let ev = engine.rx_engine.recv().unwrap();
                match ev.instrument {
                    Instrument::FutureA => engine.last_a = Some(ev),
                    Instrument::FutureB => engine.last_b = Some(ev),
                }
                if engine.last_a.is_some() && engine.last_b.is_some() {
                    engine.check_for_trades(engine.last_a.unwrap(), engine.last_b.unwrap());
                }
            }
            b.wait();

            let ev = engine.rx_engine.recv().unwrap();
            engine.last_b = Some(ev);
            engine.flatten_position(ev);
            engine.last_a = None;
            b.wait();

            for _ in 0..2 {
                let ev = engine.rx_engine.recv().unwrap();
                match ev.instrument {
                    Instrument::FutureA => engine.last_a = Some(ev),
                    Instrument::FutureB => engine.last_b = Some(ev),
                }
                if let (Some(a), Some(b_ev)) = (engine.last_a, engine.last_b) {
                    if ev.instrument == Instrument::FutureB {
                        engine.check_for_trades(a, b_ev);
                    }
                }
            }
            b.wait();

            engine
        });

        tx_eng.send(mock_ev(100, Instrument::FutureA, 100.0, 100.0)).unwrap();
        tx_eng.send(mock_ev(105, Instrument::FutureB, 80.0, 90.0)).unwrap();
        barrier.wait();
        match rx_log.recv().unwrap() {
            LogMessage::Trade(t) => assert_eq!(t.side, "Buy"),
            _ => panic!("Expected Buy"),
        }

        tx_eng.send(mock_ev(1000, Instrument::FutureB, 120.0, 120.0)).unwrap();
        barrier.wait();
        match rx_log.recv().unwrap() {
            LogMessage::Trade(t) => assert_eq!(t.side, "Flatten"),
            _ => panic!("Expected Flatten"),
        }

        tx_eng.send(mock_ev(1001, Instrument::FutureA, 200.0, 200.0)).unwrap();
        tx_eng.send(mock_ev(1002, Instrument::FutureB, 100.0, 110.0)).unwrap();
        barrier.wait();
        match rx_log.recv().unwrap() {
            LogMessage::Trade(t) => assert_eq!(t.side, "Buy"),
            _ => panic!("Expected Buy after resume"),
        }

        drop(tx_eng);
        let final_engine = handle.join().unwrap();
        assert_eq!(final_engine.inventory, 1);
    }

    #[test]
    fn test_final_summary_pnl() {
        let (tx_eng, rx_eng) = channel::unbounded();
        let (tx_log, rx_log) = channel::unbounded();
        let mut engine = EngineTask::new(rx_eng, tx_log, 1.0, 5, -1000.0);
        let handle = std::thread::spawn(move || { engine.run(); });
        tx_eng.send(mock_ev(100, Instrument::FutureA, 100.0, 100.0)).unwrap();
        tx_eng.send(mock_ev(101, Instrument::FutureB, 90.0, 95.0)).unwrap();
        tx_eng.send(mock_ev(102, Instrument::FutureA, 100.0, 100.0)).unwrap();
        tx_eng.send(mock_ev(103, Instrument::FutureB, 100.0, 110.0)).unwrap();
        drop(tx_eng);
        handle.join().unwrap();
        let mut found = false;
        while let Ok(msg) = rx_log.try_recv() {
            if let LogMessage::Finished(s) = msg {
                assert_eq!(s.final_pnl, 10.0);
                found = true;
            }
        }
        assert!(found);
    }

    #[test]
    fn test_max_exposure() {
        let (tx_eng, rx_eng) = channel::unbounded();
        let (tx_log, rx_log) = channel::unbounded();
        let mut engine = EngineTask::new(rx_eng, tx_log, 1.0, 10, -1000.0);
        let handle = std::thread::spawn(move || { engine.run(); });
        tx_eng.send(mock_ev(100, Instrument::FutureA, 100.0, 100.0)).unwrap();
        tx_eng.send(mock_ev(101, Instrument::FutureB, 80.0, 90.0)).unwrap();
        tx_eng.send(mock_ev(102, Instrument::FutureB, 70.0, 80.0)).unwrap();
        drop(tx_eng);
        handle.join().unwrap();
        let mut found = false;
        while let Ok(msg) = rx_log.try_recv() {
            if let LogMessage::Finished(s) = msg {
                assert_eq!(s.max_exposure, 2);
                found = true;
            }
        }
        assert!(found);
    }

    #[test]
    fn test_stop_loss_at_mid() {
        let (tx_eng, rx_eng) = channel::unbounded();
        let (tx_log, _) = channel::unbounded();
        let mut engine = EngineTask::new(rx_eng, tx_log, 1.0, 1, -10.0);
        tx_eng.send(mock_ev(100, Instrument::FutureA, 100.0, 100.0)).unwrap();
        tx_eng.send(mock_ev(101, Instrument::FutureB, 90.0, 95.0)).unwrap();
        tx_eng.send(mock_ev(102, Instrument::FutureB, 80.0, 86.0)).unwrap();
        drop(tx_eng);
        engine.run();
        assert!(engine.stopped);
    }

    #[test]
    fn test_mid_pnl_long_short() {
        let (tx_log, _) = channel::unbounded();
        let (_, rx_engine) = channel::unbounded();
        let mut engine = EngineTask::new(rx_engine, tx_log, 0.0, 5, -1000.0);
        engine.inventory = 1;
        engine.realized_pnl = -100.0;
        assert_eq!(engine.calculate_total_pnl_mid(mock_ev(100, Instrument::FutureB, 100.0, 110.0)), 5.0);
    }

    #[test]
    fn test_empty_run() {
        let (tx_log, rx_log) = channel::unbounded();
        let (_, rx_engine) = channel::unbounded();
        let mut engine = EngineTask::new(rx_engine, tx_log, 10.0, 1, -100.0);
        engine.finish();
        let mut found = false;
        while let Ok(msg) = rx_log.try_recv() {
            if let LogMessage::Finished(s) = msg {
                assert_eq!(s.total_lots, 0);
                found = true;
            }
        }
        assert!(found);
    }
}