// Simulator only. A transaction prompts a fresh local read. It never grants access by itself.
import StoreKit
import StoreKitTest
import XCTest
@testable import ReportsHost

private let sku = "test.woladen.woladen-ios.year"
private let fixture = "de.woladen.ios"
private let releaseScope = "woladen-ios|woladen|woladen.de|iphone+ipad|apple|\(fixture)|Woladen|\(sku)"
private let baseline = "discover,route,permitted-status"

// One Xcode order and one synthetic account. The test clock uses Unix hours.
final class LocalJournal {
    private let session: SKTestSession
    let id: UInt
    let order: String
    let expiry: Int
    let hour: Int
    private(set) var permission = 0
    var sourceAllowed = true {
        didSet { if oldValue && !sourceAllowed { permission += 1 } }
    }
    private(set) var requests = 0
    private(set) var trials = 0
    private var served = Set<String>()
    private var revision = 0
    private var prior = ""

    init(_ transaction: StoreKit.Transaction, in session: SKTestSession) throws {
        guard transaction.environment == .xcode, transaction.appBundleID == "local.woladen.reports.host",
              transaction.productID == sku, transaction.productType == .autoRenewable,
              transaction.originalID == transaction.id, transaction.revocationDate == nil,
              let id = UInt(exactly: transaction.id),
              let date = transaction.expirationDate, date > transaction.purchaseDate else {
            throw Activation.Unavailable(description: "Expected the original Woladen Xcode subscription")
        }
        self.id = id
        self.session = session
        self.order = "order-\(id)"
        self.expiry = Int(date.timeIntervalSince1970 / 3600)
        self.hour = Int(transaction.purchaseDate.timeIntervalSince1970 / 3600)
    }

    var notice: [String] {
        ["notice", "user-1", order, fixture, sku, order + "/1", releaseScope]
    }

    func lookup(_ number: Int, flags: [String] = ["1", "1", "1"]) -> [String] {
        ["lookup", "user-1", order, "lookup-\(number)"] + flags
    }

    func read(_ at: Int? = nil, user: String = "user-1") -> [String] {
        ["read", user, order, String(at ?? hour)]
    }

    private func current() -> String? {
        let matches = session.allTransactions().filter { $0.identifier == id && $0.productIdentifier == sku }
        guard matches.count == 1, let record = matches.first, let date = record.expirationDate else { return nil }
        if record.cancelDate != nil { return "refunded" }
        if date <= Date() { return "expired" }
        guard Int(date.timeIntervalSince1970 / 3600) == expiry else { return nil }
        return record.autoRenewingEnabled ? "active" : "cancelled"
    }

    func expireForTest() throws {
        try session.expireSubscription(productIdentifier: sku)
    }

    var paidNow: Bool {
        guard let status = current() else { return false }
        return status == "active" || status == "cancelled"
    }

    func answer(_ query: [String]) -> [String] {
        requests += 1
        let identity = ["apple", "user-1", order, fixture, sku]
        guard let status = current() else { return [] }
        let paid = status == "active" || status == "cancelled"
        if query == ["verify"] + identity + [order + "/1"] {
            if prior != status {
                revision += 1
                prior = status
            }
            return ["verified"] + identity + [String(revision), String(hour), status,
                                               paid ? "base" : "-", paid ? String(expiry) : "-"]
        }
        guard query.count == 5, Array(query.prefix(4)) == ["request", "woladen-ios", "user-1", order],
              sourceAllowed else { return [] }
        let key = query[4]
        let reply = ["decision"] + Array(query.dropFirst())
        if served.contains(key) { return reply + ["duplicate"] }
        if !paid {
            guard trials < 10 else { return reply + ["trial-exhausted"] }
            trials += 1
        }
        served.insert(key)
        return reply + [paid ? "subscribed" : "trial"]
    }
}

final class WoladenLifecycleTests: XCTestCase {
    @nonobjc func activated(isolation: isolated (any Actor)? = #isolation) async throws -> SKTestSession {
        let suite = Bundle(for: WoladenLifecycleTests.self)
        guard suite.bundleIdentifier == "local.woladen.reports.tests",
              Bundle.main.bundleIdentifier == "local.woladen.reports.host" else {
            throw Activation.Unavailable(description: "Only the isolated local Woladen host may run")
        }
        let url = try XCTUnwrap(suite.url(forResource: "Woladen", withExtension: "storekit"))
        let session = try SKTestSession(contentsOf: url)
        try await Activation.verify(session)
        return session
    }

    @nonobjc func purchase(in session: SKTestSession,
                           isolation: isolated (any Actor)? = #isolation) async throws -> LocalJournal {
        let transaction = try await session.buyProduct(identifier: sku)
        return try LocalJournal(transaction, in: session)
    }

    func testHandoffAndRefund() async throws {
        let session = try await activated()
        defer { session.clearTransactions() }
        let journal = try await purchase(in: session)
        var client = WoladenClient(service: journal.answer)
        let free = "free\t-\t-\t" + baseline
        let active = "active\tbase\t\(journal.expiry)\t" + baseline
        let hint = journal.notice
        for (index, value) in [(3, "de.woladen.ios.WoladenWidget"), (4, "test.woladen.woladen-play.year"),
                               (6, releaseScope.replacingOccurrences(of: "apple", with: "play"))] {
            var foreign = hint
            foreign[index] = value
            XCTAssertEqual(client.process(foreign), "reject")
        }
        XCTAssertEqual(journal.requests, 0)
        var wrongAccount = hint
        wrongAccount[1] = "user-2"
        XCTAssertEqual(client.process(wrongAccount), "reject")
        XCTAssertEqual(client.process(journal.read()), free)
        XCTAssertEqual(client.process(hint), "ok")
        XCTAssertEqual(client.process(hint), "ok")
        XCTAssertEqual(client.process(journal.read()), active)
        XCTAssertEqual(client.process(journal.read(user: "user-2")), free)
        let before = journal.requests
        for flags in [["0","1","1"], ["1","0","1"], ["1","1","0"]] {
            XCTAssertEqual(client.process(journal.lookup(1, flags: flags)), "unavailable")
        }
        XCTAssertEqual(journal.requests, before)
        journal.sourceAllowed = false
        XCTAssertEqual(client.process(journal.lookup(1)), "unavailable")
        XCTAssertEqual(client.process(journal.read()), active)
        journal.sourceAllowed = true
        XCTAssertEqual(client.process(journal.lookup(1)), "subscribed")
        XCTAssertEqual(client.process(journal.lookup(1)), "duplicate")
        XCTAssertEqual(journal.trials, 0)
        try session.disableAutoRenewForTransaction(identifier: journal.id)
        XCTAssertEqual(client.process(hint), "ok")
        XCTAssertEqual(client.process(journal.read()), "cancelled\tbase\t\(journal.expiry)\t" + baseline)
        XCTAssertEqual(client.process(journal.lookup(2)), "subscribed")
        try session.refundTransaction(identifier: journal.id)
        // The local view has not refreshed yet. A private request still sees the refund.
        XCTAssertEqual(client.process(journal.lookup(3)), "trial")
        XCTAssertEqual(client.process(hint), "ok")
        XCTAssertEqual(client.process(journal.read()), "refunded\t-\t-\t" + baseline)
        var fresh = WoladenClient(service: journal.answer)
        XCTAssertEqual(fresh.process(hint), "ok")
        XCTAssertEqual(fresh.process(journal.read()), "refunded\t-\t-\t" + baseline)
        XCTAssertEqual(fresh.process(journal.lookup(3)), "duplicate")
        XCTAssertEqual(journal.trials, 1)
    }

    func testExpiryAndTrial() async throws {
        let session = try await activated()
        defer { session.clearTransactions() }
        let journal = try await purchase(in: session)
        var client = WoladenClient(service: journal.answer)
        XCTAssertEqual(client.process(journal.notice), "ok")
        let expired = "expired\t-\t-\t" + baseline
        XCTAssertEqual(client.process(journal.read(journal.expiry-1)), "active\tbase\t\(journal.expiry)\t" + baseline)
        XCTAssertEqual(client.process(journal.read(journal.expiry)), expired)
        XCTAssertEqual(client.process(journal.read(journal.expiry-1)), expired)
        XCTAssertEqual(client.process(journal.notice), "ok")
        XCTAssertEqual(client.process(journal.read(journal.expiry-1)), expired)
        try journal.expireForTest()
        XCTAssertEqual(client.process(journal.notice), "ok")
        XCTAssertEqual(client.process(journal.read()), expired)
        for n in 1...10 {
            XCTAssertEqual(client.process(journal.lookup(n)), "trial")
        }
        var fresh = WoladenClient(service: journal.answer)
        XCTAssertEqual(fresh.process(journal.lookup(1)), "duplicate")
        XCTAssertEqual(fresh.process(journal.lookup(11)), "trial-exhausted")
        XCTAssertEqual(journal.trials, 10)
        XCTAssertEqual(fresh.process(journal.notice), "ok")
        XCTAssertEqual(fresh.process(journal.read()), expired)
    }
}
