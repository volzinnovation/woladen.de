// Optional history for one planned stop. The route and its geometry stay on the device.
import Foundation

struct TripHistory {
    let site: String
    let receipt: Int
    let basis: String
    let observedHours: Int
    let busyHours: Int
    let outageHours: Int

    private static func selection(_ plan: RoutePlan) -> String? {
        guard plan.state == .active, plan.isReadyForTrip, let station = plan.nextStop else { return nil }
        let site = station.stationID
        let windows = plan.windows.filter { $0.selectedStationID == site }
        guard site.wholeMatch(of: /site-[1-9][0-9]*/) != nil,
              plan.selectedStopIDs.first == site, !plan.invalidatedStationIDs.contains(site),
              plan.rawStations.filter({ $0.stationID == site }).count == 1,
              plan.stopSelections.filter({ $0.stationID == site }).count == 1,
              windows.count == 1, windows[0].candidateStationIDs.filter({ $0 == site }).count == 1
        else { return nil }
        return site
    }

    // The local callback implements the private service. A cached grant cannot return history.
    static func fetch(plan: RoutePlan, owner: String, order: String, request: String,
                      current: () -> (RoutePlan, String),
                      confirm: ([String]) -> Bool,
                      service: @escaping ([String]) -> [String]) -> TripHistory? {
        guard let site = selection(plan) else { return nil }
        func stillSelected() -> Bool {
            let (now, account) = current()
            return owner == account && plan.id == now.id && plan.updatedAt == now.updatedAt
                && selection(now) == site
        }
        guard stillSelected() else { return nil }
        var result: TripHistory?
        var candidate: [String]?
        var client = WoladenClient { fields in
            let key = Array(fields.dropFirst())
            let scoped = key + [site]
            let reply = service(["history"] + scoped)
            // These fixed 28 days end at Berlin midnight on Dec 27 and require 80% coverage.
            guard reply.count == 12, Array(reply.prefix(6)) == ["28d-20261227"] + scoped,
                  ["trial", "subscribed"].contains(reply[8]),
                  reply[6] == reply[8] || reply[6] == "duplicate",
                  let number = Int(reply[7]), number > 0, String(number) == reply[7],
                  let observed = Int(reply[9]), (538...672).contains(observed), String(observed) == reply[9],
                  let busy = Int(reply[10]), (0...observed).contains(busy), String(busy) == reply[10],
                  let down = Int(reply[11]), (0...(observed - busy)).contains(down), String(down) == reply[11]
            else { return [] }
            candidate = reply
            result = TripHistory(site: site, receipt: number, basis: reply[8],
                                 observedHours: observed, busyHours: busy, outageHours: down)
            return ["decision"] + key + [reply[6]]
        }
        let decision = client.process(["lookup", owner, order, request, "1", "1", "1"])
        guard ["trial", "subscribed", "duplicate"].contains(decision), stillSelected(),
              let candidate, confirm(candidate), stillSelected() else { return nil }
        return result
    }
}
