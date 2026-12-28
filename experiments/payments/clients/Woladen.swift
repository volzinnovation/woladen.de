// Shared by the command-line fixture and the isolated simulator host.
import Foundation

private let bundle = "de.woladen.ios"
private let sku = "test.woladen.woladen-ios.year"
private let release = "woladen-ios|woladen|woladen.de|iphone+ipad|apple|\(bundle)|Woladen|\(sku)"
private let existing = "discover,route,permitted-status"

private func tick(_ text: String) -> Int? {
    guard let value = Int(text), value >= 0, String(value) == text else { return nil }
    return value
}

private struct Snapshot: Equatable {
    let owner: String
    let revision: Int
    let at: Int
    let state: String
    let tier: String
    let end: Int?

    init?(_ reply: [String], for identity: [String], minimum: Int) {
        guard reply.count == 11, Array(reply.prefix(6)) == ["verified"] + identity,
              let revision = tick(reply[6]), revision >= minimum,
              let at = tick(reply[7]) else { return nil }
        owner = reply[2]
        self.revision = revision
        self.at = at
        state = reply[8]
        tier = reply[9]
        end = tick(reply[10])
        switch state {
        case "active", "cancelled", "grace":
            guard ["base", "plus"].contains(tier), let end, end > at else { return nil }
        case "pending", "interrupted", "expired", "refunded", "revoked", "abandoned":
            guard tier == "-", reply[10] == "-" else { return nil }
        default: return nil
        }
    }
}

struct WoladenClient {
    private let service: ([String]) -> [String]
    private var cache: [String: Snapshot] = [:]
    private var expiredThrough: [String: Int] = [:]
    private var delivered: [String: String] = [:]

    init(service: @escaping ([String]) -> [String]) {
        self.service = service
    }

    mutating func process(_ args: [String]) -> String {
        guard args.count >= 3, args[1].wholeMatch(of: /user-[0-9]+/) != nil,
              args[2].wholeMatch(of: /order-[0-9]+/) != nil else { return "reject" }
        let owner = args[1], order = args[2]
        switch args[0] {
        case "notice":
            // The transaction revision is a hint. Only a private reply can change the cache.
            guard args.count == 7, args[3] == bundle, args[4] == sku, args[6] == release,
                  let match = args[5].wholeMatch(of: /(order-[0-9]+)\/([1-9][0-9]*)/),
                  match.1 == order, let revision = Int(match.2) else { return "reject" }
            let identity = ["apple", owner, order, bundle, sku]
            let reply = service(["verify"] + identity + [args[5]])
            guard let next = Snapshot(reply, for: identity, minimum: revision) else { return "reject" }
            if let prior = cache[order], prior != next {
                guard prior.owner == owner, next.revision > prior.revision, next.at >= prior.at,
                      !["refunded", "revoked", "abandoned"].contains(prior.state) else { return "reject" }
            }
            cache[order] = next
            return "ok"

        case "read":
            guard args.count == 4, let hour = tick(args[3]) else { return "reject" }
            guard let value = cache[order], value.owner == owner, hour >= value.at else {
                return "free\t-\t-\t" + existing
            }
            if let end = value.end {
                let observed = max(hour, expiredThrough[order] ?? 0)
                if observed >= end {
                    expiredThrough[order] = observed
                    return "expired\t-\t-\t" + existing
                }
            }
            return [value.state, value.tier, value.end.map(String.init) ?? "-", existing].joined(separator: "\t")

        case "lookup":
            guard args.count == 7, args[3].wholeMatch(of: /lookup-[0-9]+/) != nil else { return "reject" }
            guard Array(args.suffix(3)) == ["1", "1", "1"] else { return "unavailable" }
            let request = owner + "/" + args[3]
            if let original = delivered[request] { return original == order ? "duplicate" : "reject" }
            let key = ["woladen-ios", owner, order, args[3]]
            let reply = service(["request"] + key)
            guard reply.count == 6, Array(reply.prefix(5)) == ["decision"] + key,
                  ["trial", "subscribed", "trial-exhausted", "duplicate", "unbound"].contains(reply[5])
            else { return "unavailable" }
            if ["trial", "subscribed"].contains(reply[5]) { delivered[request] = order }
            return reply[5]
        default: return "reject"
        }
    }
}
