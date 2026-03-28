#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Side {
    Buy,
    Sell,
}

impl Side {
    pub fn as_multiplier(&self) -> i32 {
        match self {
            Side::Buy => 1,
            Side::Sell => -1,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Instrument { FutureA, FutureB }

#[derive(Debug, Clone, Copy)]
pub struct MarketEvent {
    pub timestamp: i64,
    pub instrument: Instrument,
    pub bid: f64,
    pub ask: f64,
}

impl MarketEvent {
    #[inline]
    pub fn mid(&self) -> f64 {
        (self.bid + self.ask) / 2.0
    }
}
