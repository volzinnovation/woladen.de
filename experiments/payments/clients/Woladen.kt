// Standalone Android policy fixture. No Play library, accounts or receipt verification.
package lab.woladen

private const val app = "de.woladen.android"
private const val sku = "test.woladen.woladen-play.year"
private const val release = "woladen-play|woladen|woladen.de|android|play|$app|app release|$sku"
private const val existing = "discover,route,permitted-status"

private fun tick(text: String): Long? =
    text.toLongOrNull()?.takeIf { it >= 0 && it.toString() == text }

private data class Snapshot(
    val owner: String, val revision: Long, val at: Long, val state: String, val tier: String, val end: Long?
)

private fun snapshot(reply: List<String>, identity: List<String>): Snapshot? {
    if (reply.size != 11 || reply.take(6) != listOf("verified") + identity) return null
    val revision = tick(reply[6]) ?: return null
    val at = tick(reply[7]) ?: return null
    if (revision < 1) return null
    val state = reply[8]
    val tier = reply[9]
    val end = tick(reply[10])
    when (state) {
        "active", "cancelled", "grace" ->
            if (tier !in listOf("base", "plus") || end == null || end <= at) return null
        "pending", "interrupted", "expired", "refunded", "revoked", "abandoned" ->
            if (tier != "-" || reply[10] != "-") return null
        else -> return null
    }
    return Snapshot(reply[2], revision, at, state, tier, end)
}

class WoladenClient(private val service: (List<String>) -> List<String>) {
    private val cache = mutableMapOf<String, Snapshot>()
    private val expiredThrough = mutableMapOf<String, Long>()
    private val delivered = mutableMapOf<Pair<String, String>, String>()

    fun process(args: List<String>): String {
        if (args.size < 3 || !args[1].matches(Regex("user-[0-9]+")) ||
            !args[2].matches(Regex("order-[0-9]+"))) return "reject"
        val owner = args[1]
        val order = args[2]
        return when (args[0]) {
            "notice" -> {
                // A Play hint identifies the purchase across revisions. It conveys no grant.
                if (args.size != 7 || args[3] != app || args[4] != sku ||
                    args[5] != order || args[6] != release) return "reject"
                val identity = listOf("play", owner, order, app, sku)
                val reply = service(listOf("verify") + identity + args[5])
                val next = snapshot(reply, identity) ?: return "reject"
                val prior = cache[order]
                if (prior != null && prior != next && (prior.owner != owner ||
                    next.revision <= prior.revision || next.at < prior.at ||
                    prior.state in listOf("refunded", "revoked", "abandoned"))) return "reject"
                cache[order] = next
                "ok"
            }
            "read" -> {
                if (args.size != 4) return "reject"
                val hour = tick(args[3]) ?: return "reject"
                val value = cache[order]
                if (value == null || value.owner != owner || hour < value.at) return "free\t-\t-\t$existing"
                if (value.end != null) {
                    val observed = maxOf(hour, expiredThrough[order] ?: 0L)
                    if (observed >= value.end) {
                        expiredThrough[order] = observed
                        return "expired\t-\t-\t$existing"
                    }
                }
                listOf(value.state, value.tier, value.end ?: "-", existing).joinToString("\t")
            }
            "lookup" -> {
                if (args.size != 7 || !args[3].matches(Regex("lookup-[0-9]+"))) return "reject"
                if (args.takeLast(3) != listOf("1", "1", "1")) return "unavailable"
                val request = owner to args[3]
                delivered[request]?.let { return if (it == order) "duplicate" else "reject" }
                val key = listOf("woladen-play", owner, order, args[3])
                val reply = service(listOf("request") + key)
                if (reply.size != 6 || reply.take(5) != listOf("decision") + key ||
                    reply[5] !in listOf("trial", "subscribed", "trial-exhausted", "duplicate", "unbound"))
                    return "unavailable"
                if (reply[5] == "trial" || reply[5] == "subscribed") delivered[request] = order
                reply[5]
            }
            else -> "reject"
        }
    }
}
