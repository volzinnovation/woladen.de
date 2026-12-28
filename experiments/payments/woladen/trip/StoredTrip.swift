// Test host only. TripStore remains unchanged. Never link the app's network clients here.
import Combine
import CoreLocation
import Foundation

struct LiveAPIClient {
    let isEnabled = false
    struct Reply { let stations: [LiveStationSummary] }
    func lookupStations(stationIDs: [String]) async throws -> Reply { preconditionFailure() }
    func stationDetail(stationID: String) async throws -> LiveStationDetail { preconditionFailure() }
}

enum TripETAService {
    static func baseEstimate(plan: RoutePlan, currentRoutePositionM: Int) -> TripETAState { .unavailable }
    static func calculateNextStop(from: CLLocation, plan: RoutePlan) async throws -> TripETAState? {
        preconditionFailure()
    }
    static func calculateDestination(from: CLLocation, plan: RoutePlan) async throws -> TripETAState {
        preconditionFailure()
    }
}

// Disposable host only. All writers participating in this exercise must
// open their views here. Retain them only for the lifetime of this group.
@MainActor
final class TripViews {
    private final class Interval {}
    private var interval = Interval()
    private let defaults: UserDefaults
    private var stores: [TripStore] = []
    private var watchers = Set<AnyCancellable>()

    init(_ defaults: UserDefaults) { self.defaults = defaults }

    func open() -> TripStore {
        let store = TripStore(defaults: defaults)
        stores.append(store)
        // Compare successive published values. The object itself can still
        // hold the previous value when a subscriber receives the next one.
        func watch<P: Publisher>(_ publisher: P) where P.Output: Equatable, P.Failure == Never {
            publisher.removeDuplicates().dropFirst().sink { [weak self] _ in
                self?.interval = Interval()
            }.store(in: &watchers)
        }
        watch(store.$mode)
        watch(store.$activePlanID)
        watch(store.$plans)
        return store
    }

    func close() {
        interval = Interval()
        watchers.removeAll()
        stores.removeAll()
    }

    func fetch(_ store: TripStore, owner: String, order: String, request: String,
               account: () -> String, confirm: ([String]) -> Bool,
               service: @escaping ([String]) -> [String]) -> TripHistory? {
        guard stores.contains(where: { $0 === store }) else { return nil }
        let start = interval
        return TripHistory.fetch(store: store, defaults: defaults, owner: owner, order: order,
                                 request: request, account: {
            let current = account()
            return self.interval === start ? current : ""
        }, confirm: confirm, service: service)
    }
}

extension TripHistory {
    // Limit this request to a single continuous trip session. Comparing only the two
    // endpoints misses a round trip through the planning screen without a plan edit.
    @MainActor
    static func fetch(store: TripStore, defaults: UserDefaults, owner: String, order: String, request: String,
                      account: () -> String, confirm: ([String]) -> Bool,
                      service: @escaping ([String]) -> [String]) -> TripHistory? {
        // A second TripStore can save changes without publishing on the first instance.
        // A single matching ID is necessary in both the current and saved lists.
        func selected() -> RoutePlan? {
            guard store.mode == .trip, let plan = store.activePlan,
                  store.plans.filter({ $0.id == plan.id }).count == 1,
                  defaults.string(forKey: "woladen.trip.mode.v1") == WoladenMode.trip.rawValue,
                  defaults.string(forKey: "woladen.trip.activePlanID.v1") == plan.id.uuidString,
                  let data = defaults.data(forKey: "woladen.trip.plans.v1"),
                  let stored = try? JSONDecoder().decode([RoutePlan].self, from: data),
                  stored.filter({ $0.id == plan.id }) == [plan] else { return nil }
            return plan
        }
        guard let plan = selected() else { return nil }
        var interrupted = false
        let observation = store.$mode.dropFirst().sink { mode in
            if mode != .trip { interrupted = true }
        }
        defer { observation.cancel() }
        return fetch(plan: plan, owner: owner, order: order, request: request, current: {
            let identity = account()
            guard !interrupted, let current = selected() else {
                return (plan, "")
            }
            return (current, identity)
        }, confirm: confirm, service: service)
    }
}
