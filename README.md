# Pyth Stream

Pyth Stream is a real-time data streaming service that provides access to price data from the pythnet blockchain. It allows users to subscribe to price feeds over websocket and get the data pushed to them as it is published.

## Components

- **Pyth Reader**: Listens for price updates from the pythnet blockchain and pushes to NATS jetstream.
- **NATS Jetstream**: High performance queue that deduplicates and stores updates from the pyth reader.
- **Websocket Server**: Consumes data from NATS jetstream and forwards to clients over websocket.
