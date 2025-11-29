import Foundation

public protocol MarketDataFile: Sendable {
    var fileUrl: URL { get }
    
    func readBars(symbol: Symbol, interval: TimeInterval, loadAllAtOnce: Bool) throws -> AsyncThrowingStream<CandleData, Swift.Error>
    func save(strategyName: String, candleData: CandleData)
    func loadCandleData() -> CandleData?
    // Notify data provider, client is ready for another signal
    func publish() async throws
    func close()
}
