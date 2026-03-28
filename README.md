Barak HFT Simulator
High-performance simulator for Future A/B arbitrage, designed to process high-frequency market data in Rust.

Project Structure
The system is built as a pipeline of four main components to ensure speed and data integrity:

File Readers (2 Readers): Two separate workers, one for each CSV file (Future A and Future B). They read the raw data from the disk simultaneously.

Streamer (Synchronizer): This component merges the two data sources into a single, unified stream. It compares the timestamps (TS) and ensures that events are fed into the engine in the correct chronological order.

Engine: The "brain" of the system. It receives the unified stream and decides when to Buy, Sell, or Flatten positions based on the price difference between the two instruments.

Logger: A dedicated background task that collects all trade events and system messages, ensuring that logging doesn't slow down the trading logic.

Engine Logic and Time Synchronization
The engine uses Future A as a reference price to trade Future B.

Why handle Large Timestamp Gaps?
In high-frequency trading, data synchronization is critical. We monitor the difference between the timestamps of the two instruments for a key reason:

Staleness Prevention: If the gap between the last update of Future A and Future B is too large (over 500ms), the data is considered "stale."

Risk Mitigation: A large gap usually means one side of the market is lagging or disconnected. Trading on "old" prices is dangerous and can lead to significant losses.

Automatic Flattening: When a large gap is detected, the engine immediately closes any open positions (Flatten) and waits for the data to become synchronized again before resuming trades.

Key Constraints
X (Threshold): The price difference required to trigger a trade.

Y (Inventory): The maximum number of lots the engine is allowed to hold.

Z (Stop-Loss): The PNL limit that triggers an emergency shutdown.