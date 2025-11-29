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
func contractEqualityAndLabel() {
    let a = TestContract(type: "stock", symbol: "AAPL", exchangeId: "NASDAQ", currency: "USD")
    let b = TestContract(type: "stock", symbol: "AAPL", exchangeId: "NASDAQ", currency: "USD")
    let c = TestContract(type: "future", symbol: "ES", exchangeId: "CME", currency: "USD")

    #expect(a == b)
    #expect(a.hashValue == b.hashValue)
    #expect(a != c)
    #expect(a.label == "AAPL USD NASDAQ stock")
}

@Test
func quoteEqualityUsesContract() {
    let contract = TestContract(type: "stock", symbol: "AAPL", exchangeId: "NASDAQ", currency: "USD")
    let other = TestContract(type: "stock", symbol: "MSFT", exchangeId: "NASDAQ", currency: "USD")
    let now = Date()

    let quote = Quote(contract: contract, date: now, bidPrice: 100, askPrice: 101, lastPrice: 100.5, volume: 10_000)
    let matching = Quote(contract: contract, date: now, bidPrice: 100, askPrice: 101, lastPrice: 100.5, volume: 10_000)
    let differentContract = Quote(contract: other, date: now, bidPrice: 100, askPrice: 101, lastPrice: 100.5, volume: 10_000)

    #expect(quote == matching)
    #expect(quote != differentContract)
}

@Test
func barEqualityIsTimeBased() {
    let barA = Bar(timeOpen: 1000, interval: 60, priceOpen: 1, priceHigh: 2, priceLow: 0.5, priceClose: 1.5, volume: 100)
    let barB = Bar(timeOpen: 1000, interval: 60, priceOpen: 2, priceHigh: 3, priceLow: 1, priceClose: 2.5, volume: 200)
    let barC = Bar(timeOpen: 2000, interval: 60, priceOpen: 1, priceHigh: 2, priceLow: 0.5, priceClose: 1.5, volume: 100)

    #expect(barA == barB)
    #expect(barA != barC)
    #expect(Set([barA, barB, barC]).count == 2)
}

@Test
func tradingHoursOpenAndNextEvent() {
    let now = Date()
    let openSession = TradingHour(
        open: now.addingTimeInterval(-1800),
        close: now.addingTimeInterval(1800),
        status: "OPEN",
        tickValue: 12.5,
        tickSize: 0.25
    )
    let futureSession = TradingHour(
        open: now.addingTimeInterval(3600),
        close: now.addingTimeInterval(7200),
        status: "OPEN",
        tickValue: 12.5,
        tickSize: 0.25
    )

    let result = [openSession, futureSession].isMarketOpen()
    #expect(result.isOpen)
    #expect(result.timeUntilChange ?? 0 > 0)

    let closedResult = [futureSession].isMarketOpen()
    #expect(!closedResult.isOpen)
    #expect(closedResult.timeUntilChange ?? 0 > 0)
}
