import Foundation

func drive(id: UUID = UUID()) -> RoutePlan {
    let time = Date(timeIntervalSince1970: 0)
    let route = TripRouteSnapshot(
        origin: RouteEndpoint(lat: 0, lon: 0, label: "Start"),
        destination: RouteEndpoint(lat: 0, lon: 0, label: "End"),
        summary: RouteSummary(source: "fixture", distanceM: 650000, durationS: 23400,
                              geometry: RouteGeometry(coordinates: [])),
        filter: RouteFilterPayload(filter: FilterState()), initialSOCPercent: 75, calculatedAt: time)
    let settings = VehicleEnergySettings()
    let ids = ["site-1", "site-2"]
    let stations = zip(ids, [240000, 500000]).map {
        TripStationSnapshot(stationID: $0, operatorName: "Example", routePositionM: $1,
                            availabilityStatus: .free, availableEVSEs: 1, totalEVSEs: 1)
    }
    let energy = EnergyRoutePlanner.build(
        routeDistanceM: route.distanceM, stations: stations, selectedStationIDs: ids,
        initialSOCPercent: 75, settings: settings, providerMode: .prefer, selectedProviderNames: [])
    precondition(energy.isFeasible && energy.windows.compactMap(\.selectedStationID) == ids)
    let stops = ids.map { TripStopSelection(stationID: $0, state: .planned, selectedAt: time) }
    return RoutePlan(id: id, name: "Fixture", route: route, vehicleSettings: settings,
                     rawStations: stations.reversed(), windows: energy.windows, stopSelections: stops,
                     invalidatedStationIDs: energy.invalidatedStationIDs, providerMode: .prefer,
                     selectedProviderNames: [], state: .active, createdAt: time, updatedAt: time)
}

#if !os(iOS)
@main
struct Drive {
    static func main() {
        let baseline = drive()
        while let command = readLine() {
            let args = command.components(separatedBy: "\t")
            guard args.count == 2 else { print("hidden"); fflush(nil); continue }
            let mode = args[0]
            var plan = baseline
            switch mode {
            case "retry":
                // Identical trip identity even in a new process. Only this
                // local round trip sees the plan. Never save the callback ID.
                let saved = drive(id: UUID(uuidString: "00000000-0000-4000-8000-000000000001")!)
                let copy = try! JSONEncoder().encode(saved)
                plan = try! JSONDecoder().decode(RoutePlan.self, from: copy)
                precondition(saved == plan)
            case "second": plan.stopSelections[0].state = .completed
            case "finished": plan.state = .completed
            case "draft": plan.state = .draft
            case "duplicate": plan.rawStations.append(plan.rawStations[1])
            case "conflict": plan.stopSelections.append(plan.stopSelections[0])
            case "unready": plan.windows[1].selectedStationID = nil
            case "different": plan.windows[0].selectedStationID = "site-2"
            case "invalidated": plan.invalidatedStationIDs = ["site-1"]
            case "first", "early", "switch", "moved", "revised", "replaced", "late-switch", "late-move": break
            default: print("hidden"); fflush(nil); continue
            }
            let captured = plan
            let attempt = mode == "retry" ? [UUID().uuidString.lowercased()] : []
            var latest = plan
            var user = mode == "early" ? "user-3" : "user-1"
            let report = TripHistory.fetch(plan: plan, owner: "user-1", order: "order-1", request: args[1],
                                           current: { (latest, user) }, confirm: { body in
                print((["confirm"] + attempt + body).joined(separator: "\t"))
                fflush(nil)
                let accepted = readLine()?.components(separatedBy: "\t")
                if mode == "late-switch" { user = "user-3" }
                if mode == "late-move" { latest.stopSelections[0].state = .completed }
                return accepted == ["current"] + attempt + body
            }) { fields in
                print((fields + attempt).joined(separator: "\t"))
                fflush(nil)
                let reply = readLine()?.components(separatedBy: "\t") ?? []
                if mode == "retry" {
                    guard reply.count == 14, reply.starts(with: ["report"] + attempt),
                          reply[8] == "duplicate" else { return [] }
                    return Array(reply.dropFirst(2))
                }
                switch mode {
                case "switch": user = "user-3"
                case "moved": latest.stopSelections[0].state = .skipped
                case "revised": latest.updatedAt = latest.updatedAt.addingTimeInterval(1)
                case "replaced": latest = drive()
                default: break
                }
                return reply
            }
            precondition(plan == captured && plan.nextStop?.availabilityStatus == .free)
            if let r = report {
                print([r.site, String(r.receipt), r.basis, String(r.observedHours),
                       String(r.busyHours), String(r.outageHours)].joined(separator: "\t"))
            } else { print("hidden") }
            fflush(nil)
        }
    }
}
#endif
