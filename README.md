# TradeBrokerage

Protocol definitions for building brokerage integrations that publish market data, place orders, and search tradable contracts. The package is a lightweight abstraction layer and relies on downstream implementations (for example using [`IBKit`](https://github.com/TradeWithIt/IBKit)) to talk to real broker APIs.

## Features
- `Market`, `MarketData`, `MarketOrder`, and `MarketSearch` protocols to separate quoting, execution, and discovery concerns.
- Stream-oriented APIs using `AsyncThrowingStream` for live market data and quotes.
- `MarketDataKey` helper keys for passing metadata (buffering and snapshot paths) through `userInfo`.
- Works on iOS 17+ and macOS 15+ with Swift 6.2.

## Requirements
- Swift 6.2 or newer
- iOS 17+ or macOS 15+
- Xcode 16+ recommended for development

## Installation
Add the package to your `Package.swift`:

```swift
dependencies: [
    .package(url: "https://github.com/TradeWithIt/TradeBrokerage.git", branch: "main")
],
targets: [
    .target(
        name: "YourApp",
        dependencies: [
            .product(name: "TradeBrokerage", package: "TradeBrokerage")
        ]
    )
]
```

The package currently depends on [`IBKit`](https://github.com/TradeWithIt/IBKit) for common contract and account types. Your concrete brokerage implementation should speak to a broker API of your choice.

## Usage
Implement the protocols that match the capabilities of your brokerage service. Most consumers adopt the `Market` typealias, which combines market data, search, and order entry into a single surface.

```swift
import TradeBrokerage
import IBKit

/// Example scaffold; replace bodies with real broker API calls.
final actor PaperBrokerage: Market {
    enum BrokerError: Error { case notConnected }

    private var client: IBClient? // Provided by IBKit
    var account: Account? { client?.account }

    func connect() async throws {
        client = try await IBClient.connect()
    }

    func disconnect() async throws {
        try await client?.disconnect()
    }

    func search(nameOrSymbol symbol: Symbol) async throws -> [any Contract] {
        try await client?.searchContracts(symbol) ?? []
    }

    func marketData(
        contract product: any Contract,
        interval: TimeInterval,
        userInfo: [String: Any]
    ) throws -> AsyncThrowingStream<CandleData, Error> {
        guard let client else { throw BrokerError.notConnected }
        return try client.streamCandles(for: product, interval: interval, userInfo: userInfo)
    }

    func marketDataSnapshot(
        contract product: any Contract,
        interval: TimeInterval,
        startDate: Date,
        endDate: Date?,
        userInfo: [String: Any]
    ) throws -> AsyncThrowingStream<CandleData, Error> {
        guard let client else { throw BrokerError.notConnected }
        return try client.streamSnapshot(for: product, interval: interval, startDate: startDate, endDate: endDate, userInfo: userInfo)
    }

    func unsubscribeMarketData(contract: any Contract, interval: TimeInterval) async throws {
        guard let client else { throw BrokerError.notConnected }
        try await client.unsubscribe(product: contract, interval: interval)
    }

    func quotePublisher(contract product: any Contract) throws -> AsyncThrowingStream<Quote, Error> {
        guard let client else { throw BrokerError.notConnected }
        return try client.streamQuote(for: product)
    }

    func tradingHour(_ product: any Contract) async throws -> [TradingHour] {
        guard let client else { throw BrokerError.notConnected }
        return try await client.tradingHours(for: product)
    }

    func cancelAllOrders() async throws {
        guard let client else { throw BrokerError.notConnected }
        try await client.cancelAllOrders()
    }
    func cancelOrder(orderId: Int) async throws {
        guard let client else { throw BrokerError.notConnected }
        try await client.cancelOrder(orderId)
    }

    func makeLimitOrder(
        contract product: any Contract,
        action: OrderAction,
        price: Double,
        quantity: Double,
        group: String?
    ) async throws {
        guard let client else { throw BrokerError.notConnected }
        try await client.submitLimitOrder(product, action: action, price: price, quantity: quantity, group: group)
    }

    // Implement remaining order APIs (market, stop, trailing, etc.)
}
```

Use `MarketDataKey` to pass optional metadata through the `userInfo` parameter:

```swift
let stream = try broker.marketData(
    contract: contract,
    interval: 60, // 1-minute bars
    userInfo: [MarketDataKey.bufferInfo.rawValue: 54_000]
)
```

## Project Structure
- `Sources/TradeBrokerage`: Core protocol definitions and helper typealiases.
- `Tests/TradeBrokerageTests`: Placeholder test target for your concrete implementation.

## Development
- Build: `swift build`
- Tests: `swift test` (extend the test target with checks for your implementation)
- SwiftFormat/Lint: not configured; follow Swift API Design Guidelines.

## Contributing
Issues and pull requests are welcome. Please include:
- A short description of the feature or fix
- Tests or usage examples when possible
- Notes on broker-specific behavior if relevant

## License
This project is available under the MIT license. See `LICENSE` for details.
