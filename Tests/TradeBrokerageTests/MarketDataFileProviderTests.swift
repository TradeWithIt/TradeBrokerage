import Foundation
import Testing
@testable import TradeBrokerage

private struct TestContract: Contract {
    let type: String
    let symbol: String
    let exchangeId: String
    let currency: String
}

@Test
func connectFailsWhenSnapshotsMissing() async {
    let tempDir = FileManager.default.temporaryDirectory.appendingPathComponent("missing-\(UUID().uuidString)")
    let provider = MarketDataFileProvider(snapshotsDirectory: tempDir)

    await #expect(throws: MarketDataFileProvider.Error.self) {
        try await provider.connect()
    }
}

@Test
func snapshotStreamDeliversSavedBars() async throws {
    let tempDir = FileManager.default.temporaryDirectory.appendingPathComponent("snapshots-\(UUID().uuidString)")
    try FileManager.default.createDirectory(at: tempDir, withIntermediateDirectories: true)

    let provider = MarketDataFileProvider(snapshotsDirectory: tempDir)
    let contract = TestContract(type: "stock", symbol: "AAPL", exchangeId: "NASDAQ", currency: "USD")
    let bars = [
        Bar(timeOpen: 1, interval: 60, priceOpen: 100, priceHigh: 105, priceLow: 95, priceClose: 102, volume: 1000),
        Bar(timeOpen: 61, interval: 60, priceOpen: 102, priceHigh: 108, priceLow: 101, priceClose: 107, volume: 1200)
    ]
    let fileURL = tempDir.appendingPathComponent("sample.txt")
    let writer = KlineMarketDataFile(fileUrl: fileURL)
    writer.save(strategyName: "demo", candleData: CandleData(symbol: contract.symbol, interval: 60, bars: bars))

    let stream = try provider.marketDataSnapshot(
        contract: contract,
        interval: 60,
        startDate: Date(timeIntervalSince1970: 0),
        endDate: Date(),
        userInfo: [MarketDataKey.snapshotFileURL.rawValue: fileURL]
    )

    var iterator = stream.makeAsyncIterator()
    let first = try await iterator.next()

    #expect(first?.symbol == contract.symbol)
    #expect(first?.bars.count == bars.count)
    #expect(first?.bars.first?.priceClose == bars.first?.priceClose)
}

@Test
func streamingMarketDataYieldsFirstBar() async throws {
    let tempDir = FileManager.default.temporaryDirectory.appendingPathComponent("stream-\(UUID().uuidString)")
    try FileManager.default.createDirectory(at: tempDir, withIntermediateDirectories: true)

    let provider = MarketDataFileProvider(snapshotsDirectory: tempDir)
    let contract = TestContract(type: "stock", symbol: "MSFT", exchangeId: "NASDAQ", currency: "USD")
    let bars = [
        Bar(timeOpen: 1, interval: 60, priceOpen: 200, priceHigh: 205, priceLow: 195, priceClose: 201, volume: 500)
    ]
    let fileURL = tempDir.appendingPathComponent("stream.txt")
    let writer = KlineMarketDataFile(fileUrl: fileURL)
    writer.save(strategyName: "demo", candleData: CandleData(symbol: contract.symbol, interval: 60, bars: bars))

    let stream = try provider.marketData(
        contract: contract,
        interval: 60,
        userInfo: [MarketDataKey.snapshotFileURL.rawValue: fileURL]
    )

    var iterator = stream.makeAsyncIterator()
    let first = try await iterator.next()

    #expect(first?.bars.count == 1)
    #expect(first?.bars.first?.priceOpen == 200)
}
