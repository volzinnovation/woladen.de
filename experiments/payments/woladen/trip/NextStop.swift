// Optional synthetic report service in the simulator test target only.
import StoreKitTest
import XCTest
@testable import ReportsHost

private final class StopDesk {
    let journal: LocalJournal
    private var issuedDecision: [String: String] = [:]
    private var receipts: [String: (site: String, number: Int, basis: String, permission: Int)] = [:]

    init(_ journal: LocalJournal) {
        self.journal = journal
    }

    func answer(_ fields: [String]) -> [String] {
        guard fields.count == 6, fields[0] == "history",
              ["site-1", "site-2"].contains(fields[5]) else { return [] }
        let key = fields[4], site = fields[5]
        if let prior = receipts[key], prior.site != site { return [] }
        let scope = Array(fields[1...4])
        let reply = journal.answer(["request"] + scope)
        guard reply.count == 6, Array(reply[0...4]) == ["decision"] + scope else { return [] }
        let decision = reply[5]
        if decision == "trial" || decision == "subscribed" {
            receipts[key] = (site, receipts.count + 1, decision, journal.permission)
        }
        let body = current(Array(fields.dropFirst()), decision)
        if !body.isEmpty { issuedDecision[key] = decision }
        return body
    }

    // Re-reading never issues a lookup. A paid result cannot turn into a trial while in flight.
    func confirm(_ body: [String]) -> Bool {
        guard body.count == 12, issuedDecision[body[4]] == body[6] else { return false }
        return current(Array(body[1...5]), body[6]) == body
    }

    private func current(_ scope: [String], _ decision: String) -> [String] {
        let site = scope[4]
        guard Array(scope.prefix(3)) == ["woladen-ios", "user-1", journal.order],
              let receipt = receipts[scope[3]], receipt.site == site,
              decision == receipt.basis || decision == "duplicate",
              journal.sourceAllowed, journal.permission == receipt.permission,
              receipt.basis == "trial" || journal.paidNow else { return [] }
        let header = ["28d-20261227"] + scope
        let hours = site == "site-1" ? ["666", "68", "6"] : ["672", "52", "48"]
        return header + [decision, String(receipt.number), receipt.basis] + hours
    }
}

extension WoladenLifecycleTests {
    @MainActor func testRestoredStopDuringConfirmation() async throws {
        let session = try await activated()
        defer { session.clearTransactions() }
        let journal = try await purchase(in: session)
        let desk = StopDesk(journal)
        let name = "local.woladen.replay." + UUID().uuidString
        let defaults = try XCTUnwrap(UserDefaults(suiteName: name))
        defer { defaults.removePersistentDomain(forName: name) }
        let plan = drive()
        let key = "woladen.trip.plans.v1"
        let original = try JSONEncoder().encode([plan])
        defaults.set(original, forKey: key)
        defaults.set(plan.id.uuidString, forKey: "woladen.trip.activePlanID.v1")
        defaults.set(WoladenMode.trip.rawValue, forKey: "woladen.trip.mode.v1")
        let views = TripViews(defaults)
        var current = views.open()
        let editor = views.open()
        func leaveAndReturn() {
            editor.requestPlanEditing(plan.id)
            XCTAssertEqual(editor.mode, .plan)
            editor.clearPlanEditingRequest()
            editor.mode = .trip
        }
        func skipAndRestore() {
            // A second view can appear after the lookup starts. Inject a
            // byte-for-byte restoration, not an ordinary navigation action.
            let other = views.open()
            other.skipNextStop()
            XCTAssertEqual(views.open().activePlan?.nextStop?.stationID, "site-2")
            defaults.set(original, forKey: key)
            XCTAssertEqual(views.open().activePlan, plan)
        }
        func control(_ number: Int, change: () -> Void) -> TripHistory? {
            TripHistory.fetch(store: current, defaults: defaults, owner: "user-1", order: journal.order,
                              request: "lookup-\(number)", account: { "user-1" }, confirm: { body in
                change()
                return desk.confirm(body)
            }, service: desk.answer)
        }
        var confirmations = 0
        func lookup(_ number: Int, duringAnswer: @escaping () -> Void = {},
                    change: () -> Void = {}) -> TripHistory? {
            views.fetch(current, owner: "user-1", order: journal.order,
                        request: "lookup-\(number)", account: { "user-1" }, confirm: { body in
                confirmations += 1
                let approved = desk.confirm(body)
                XCTAssertTrue(approved)
                change()
                return approved
            }, service: { fields in
                let reply = desk.answer(fields)
                duringAnswer()
                return reply
            })
        }

        // An unchanged first view cannot see either interruption on its own.
        XCTAssertEqual(control(1, change: leaveAndReturn)?.site, "site-1")
        XCTAssertEqual(control(2, change: skipAndRestore)?.site, "site-1")
        XCTAssertNil(lookup(3, change: leaveAndReturn))
        XCTAssertNil(lookup(4, change: skipAndRestore))
        XCTAssertEqual(lookup(4)?.basis, "subscribed")
        XCTAssertEqual(confirmations, 3)

        try journal.expireForTest()
        XCTAssertNil(lookup(5, duringAnswer: skipAndRestore))
        XCTAssertEqual(confirmations, 3)
        XCTAssertEqual(journal.trials, 1)
        views.close()
        let before = journal.requests
        XCTAssertNil(lookup(5))
        XCTAssertEqual(journal.requests, before)
        current = views.open()
        let retry = try XCTUnwrap(lookup(5))
        XCTAssertEqual(retry.receipt, 5)
        XCTAssertEqual(retry.basis, "trial")
        XCTAssertEqual(retry.site, "site-1")
        XCTAssertEqual(journal.trials, 1)

        // Reopening without changing any persisted value still ends the
        // previous request. A later permission withdrawal prevents recovery.
        XCTAssertNil(lookup(6, change: { views.close() }))
        current = views.open()
        journal.sourceAllowed = false
        journal.sourceAllowed = true
        XCTAssertNil(lookup(6))
        XCTAssertEqual(journal.trials, 2)
        XCTAssertEqual(current.activePlan, plan)
        XCTAssertEqual(confirmations, 5)
        views.close()
    }

    @MainActor func testPersistedTripDuringCheckout() async throws {
        let session = try await activated()
        defer { session.clearTransactions() }
        let journal = try await purchase(in: session)
        let name = "local.woladen.reports." + UUID().uuidString
        let defaults = try XCTUnwrap(UserDefaults(suiteName: name))
        defer { defaults.removePersistentDomain(forName: name) }
        let plan = drive()
        defaults.set(try JSONEncoder().encode([plan]), forKey: "woladen.trip.plans.v1")
        var store = TripStore(defaults: defaults)
        let desk = StopDesk(journal)
        var confirmations = 0
        func lookup(_ number: Int, change: () -> Void = {}) -> TripHistory? {
            TripHistory.fetch(store: store, defaults: defaults, owner: "user-1", order: journal.order,
                              request: "lookup-\(number)", account: { "user-1" }, confirm: { body in
                confirmations += 1
                let approved = desk.confirm(body)
                XCTAssertTrue(approved)
                change()
                return approved
            }, service: desk.answer)
        }

        XCTAssertNil(lookup(1))
        XCTAssertEqual(journal.requests, 0)
        XCTAssertTrue(store.activate(planID: plan.id))
        let first = try XCTUnwrap(lookup(1))
        XCTAssertEqual(first.basis, "subscribed")
        XCTAssertEqual(first.site, "site-1")
        let original = try XCTUnwrap(store.activePlan)
        try journal.expireForTest()
        XCTAssertNil(lookup(2) {
            store.requestPlanEditing(plan.id)
            store.clearPlanEditingRequest()
            store.mode = .trip
        })
        XCTAssertEqual(store.activePlan, original)
        XCTAssertEqual(store.mode, .trip)
        XCTAssertEqual(journal.trials, 1)
        XCTAssertEqual(confirmations, 2)
        store = TripStore(defaults: defaults)
        let recovered = try XCTUnwrap(lookup(2))
        XCTAssertEqual(recovered.basis, "trial")
        XCTAssertEqual(recovered.receipt, 2)
        XCTAssertEqual(journal.trials, 1)
        XCTAssertNil(lookup(3) { store.skipNextStop() })
        XCTAssertEqual(journal.trials, 2)
        store = TripStore(defaults: defaults)
        XCTAssertEqual(store.activePlan?.nextStop?.stationID, "site-2")
        XCTAssertNil(lookup(3))
        XCTAssertEqual(lookup(4)?.site, "site-2")
        XCTAssertNil(lookup(5) { store.endTrip() })
        let count = journal.requests
        store = TripStore(defaults: defaults)
        XCTAssertNil(store.activePlan)
        XCTAssertEqual(store.plan(id: plan.id)?.state, .completed)
        XCTAssertNil(lookup(5))
        XCTAssertEqual(journal.requests, count)
        XCTAssertEqual(journal.trials, 4)
        XCTAssertEqual(confirmations, 6)

        // Two separate views of the same suite. Only the second sees the skip.
        defaults.set(try JSONEncoder().encode([plan]), forKey: "woladen.trip.plans.v1")
        store = TripStore(defaults: defaults)
        XCTAssertTrue(store.activate(planID: plan.id))
        let other = TripStore(defaults: defaults)
        XCTAssertNil(lookup(6) { other.skipNextStop() })
        XCTAssertEqual(store.activePlan?.nextStop?.stationID, "site-1")
        XCTAssertEqual(other.activePlan?.nextStop?.stationID, "site-2")
        XCTAssertEqual(journal.trials, 5)
        let prior = journal.requests
        XCTAssertNil(lookup(7))
        let updated = try XCTUnwrap(other.activePlan)
        defaults.set(try JSONEncoder().encode([updated, updated]), forKey: "woladen.trip.plans.v1")
        store = TripStore(defaults: defaults)
        XCTAssertEqual(store.plans.count, 2)
        XCTAssertNil(lookup(7))
        XCTAssertEqual(journal.requests, prior)
        defaults.set(try JSONEncoder().encode([updated]), forKey: "woladen.trip.plans.v1")
        XCTAssertNil(lookup(7)) // The current store still has two matching plans.
        XCTAssertEqual(journal.requests, prior)
        store = TripStore(defaults: defaults)
        XCTAssertEqual(lookup(7)?.site, "site-2")
        XCTAssertEqual(journal.trials, 6)
        XCTAssertEqual(confirmations, 8)
    }

    func testStoreAndNextStop() async throws {
        let session = try await activated()
        defer { session.clearTransactions() }
        let journal = try await purchase(in: session)
        let desk = StopDesk(journal)
        let route = drive()
        var second = route
        second.stopSelections[0].state = .completed
        var latest = route
        var cache = WoladenClient(service: journal.answer)
        XCTAssertEqual(cache.process(journal.notice), "ok")
        let paid = cache.process(journal.read())
        XCTAssertTrue(paid.hasPrefix("active\t"))

        func lookup(_ n: Int, move: Bool = false) -> TripHistory? {
            TripHistory.fetch(plan: latest, owner: "user-1", order: journal.order,
                              request: "lookup-\(n)", current: { (latest, "user-1") },
                              confirm: desk.confirm) { fields in
                let reply = desk.answer(fields)
                if move { latest = second }
                return reply
            }
        }

        let first = try XCTUnwrap(lookup(1))
        XCTAssertEqual(first.site, "site-1")
        XCTAssertEqual(first.basis, "subscribed")
        XCTAssertEqual(first.observedHours, 666)
        XCTAssertEqual(lookup(1)?.receipt, first.receipt)
        journal.sourceAllowed = false
        XCTAssertNil(lookup(1))
        XCTAssertNil(lookup(2))
        journal.sourceAllowed = true
        XCTAssertNil(lookup(1))
        XCTAssertNil(lookup(2, move: true))
        XCTAssertEqual(latest.nextStop?.stationID, "site-2")
        XCTAssertNil(lookup(2)) // That request was already bound to the first stop.
        let next = try XCTUnwrap(lookup(3))
        XCTAssertEqual(next.site, "site-2")
        XCTAssertEqual(next.outageHours, 48)
        XCTAssertEqual(next.basis, "subscribed")
        XCTAssertEqual(journal.trials, 0)
        try session.refundTransaction(identifier: journal.id)
        XCTAssertEqual(cache.process(journal.read()), paid)
        XCTAssertNil(lookup(3))
        XCTAssertEqual(lookup(4)?.basis, "trial")
        XCTAssertEqual(lookup(4)?.basis, "trial")
        XCTAssertEqual(journal.trials, 1)
        XCTAssertEqual(cache.process(journal.notice), "ok")
        XCTAssertTrue(cache.process(journal.read()).hasPrefix("refunded\t"))
        XCTAssertEqual(latest, second)
        XCTAssertEqual(latest.nextStop?.availabilityStatus, .free)
    }

    func testLastTrialDuringStopChange() async throws {
        let session = try await activated()
        defer { session.clearTransactions() }
        let journal = try await purchase(in: session)
        let desk = StopDesk(journal)
        let route = drive()
        var moved = route
        moved.stopSelections[0].state = .completed
        var screen = route
        var cache = WoladenClient(service: journal.answer)
        XCTAssertEqual(cache.process(journal.notice), "ok")
        try journal.expireForTest()
        XCTAssertFalse(journal.paidNow)
        XCTAssertTrue(cache.process(journal.read()).hasPrefix("active\t"))

        // Each attempt starts with a new client. Only the private desk remembers receipts.
        func lookup(_ number: Int, advance: Bool = false) -> TripHistory? {
            TripHistory.fetch(plan: screen, owner: "user-1", order: journal.order,
                              request: "lookup-\(number)", current: { (screen, "user-1") },
                              confirm: { body in
                let approved = desk.confirm(body)
                if advance {
                    XCTAssertTrue(approved)
                    XCTAssertEqual(body[8], "trial")
                    screen = moved
                }
                return approved
            }, service: desk.answer)
        }

        for n in 1...9 {
            XCTAssertEqual(lookup(n)?.basis, "trial")
        }
        XCTAssertEqual(journal.trials, 9)
        XCTAssertNil(lookup(10, advance: true))
        XCTAssertEqual(screen.nextStop?.stationID, "site-2")
        XCTAssertEqual(journal.trials, 10)
        XCTAssertNil(lookup(10))  // A receipt for site 1 cannot be reassigned.
        XCTAssertNil(lookup(11))
        screen = route
        let restored = try XCTUnwrap(lookup(10))
        XCTAssertEqual(restored.site, "site-1")
        XCTAssertEqual(restored.receipt, 10)
        XCTAssertEqual(restored.basis, "trial")
        XCTAssertEqual(lookup(10)?.receipt, restored.receipt)
        journal.sourceAllowed = false
        journal.sourceAllowed = true
        XCTAssertNil(lookup(10))
        XCTAssertNil(lookup(11))
        XCTAssertEqual(journal.trials, 10)
        XCTAssertEqual(cache.process(journal.notice), "ok")
        XCTAssertTrue(cache.process(journal.read()).hasPrefix("expired\t"))
        XCTAssertEqual(screen.nextStop?.availabilityStatus, .free)
    }

    func testRefundDuringDelivery() async throws {
        let session = try await activated()
        defer { session.clearTransactions() }
        let journal = try await purchase(in: session)
        let desk = StopDesk(journal)
        let route = drive()
        var confirmations = 0
        func lookup(_ number: Int, change: () -> Void = {}) -> TripHistory? {
            TripHistory.fetch(plan: route, owner: "user-1", order: journal.order,
                              request: "lookup-\(number)", current: { (route, "user-1") },
                              confirm: { body in
                confirmations += 1
                XCTAssertTrue(desk.confirm(body))
                for (index, value) in [(1, "woladen-play"), (2, "user-2"), (3, "order-other"),
                                       (4, "lookup-999"), (5, "site-2"),
                                       (6, body[6] == "duplicate" ? body[8] : "duplicate"),
                                       (7, "999"), (9, "665")] {
                    var altered = body
                    altered[index] = value
                    XCTAssertFalse(desk.confirm(altered))
                }
                change()
                return desk.confirm(body)
            }, service: desk.answer)
        }

        XCTAssertEqual(lookup(1)?.basis, "subscribed")
        XCTAssertNil(lookup(2) {
            journal.sourceAllowed = false
            journal.sourceAllowed = true
        })
        XCTAssertNil(lookup(2))
        XCTAssertEqual(confirmations, 2)
        XCTAssertNil(lookup(3) {
            do { try session.refundTransaction(identifier: journal.id) }
            catch { XCTFail("Local refund failed: \(error)") }
        })
        XCTAssertFalse(journal.paidNow)
        XCTAssertNil(lookup(3))
        XCTAssertEqual(journal.trials, 0)
        let trial = try XCTUnwrap(lookup(4))
        XCTAssertEqual(trial.basis, "trial")
        XCTAssertEqual(lookup(4)?.receipt, trial.receipt)
        XCTAssertEqual(journal.trials, 1)
        XCTAssertEqual(confirmations, 5)
        XCTAssertEqual(journal.requests, 7)
        XCTAssertEqual(route.nextStop?.availabilityStatus, .free)
    }
}
