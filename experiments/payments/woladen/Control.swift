// Compile this test instead of the transaction suite during the preflight.
import StoreKitTest
import XCTest
@testable import ReportsHost

final class SessionControlTests: XCTestCase {
    func testErrorRoundTrip() async throws {
        let suite = Bundle(for: SessionControlTests.self)
        XCTAssertEqual(suite.bundleIdentifier, "local.woladen.reports.tests")
        XCTAssertEqual(Bundle.main.bundleIdentifier, "local.woladen.reports.host")
        let url = try XCTUnwrap(suite.url(forResource: "Woladen", withExtension: "storekit"))
        let session = try SKTestSession(contentsOf: url)
        defer { session.resetToDefaultState() }
        try await Activation.verify(session)
        var calls = 0
        var client = WoladenClient { _ in calls += 1; return [] }
        let base = ["user-1", "order-1"]
        XCTAssertEqual(client.process(["read"] + base + ["0"]), "free\t-\t-\tdiscover,route,permitted-status")
        XCTAssertEqual(client.process(["notice"] + base + ["wrong", "wrong", "order-1/1", "wrong"]), "reject")
        XCTAssertEqual(client.process(["lookup"] + base + ["lookup-1", "1", "0", "1"]), "unavailable")
        XCTAssertEqual(calls, 0)
        XCTAssertTrue(session.allTransactions().isEmpty)
    }
}
