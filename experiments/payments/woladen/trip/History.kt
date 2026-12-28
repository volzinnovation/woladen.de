package lab.woladen

import de.woladen.android.model.RoutePlan
import de.woladen.android.model.RoutePlanState

// Optional history for one planned stop. No route, vehicle, location or label leaves the model.
data class TripHistory(val site: String, val receipt: Long, val basis: String,
                       val observedHours: Int, val busyHours: Int, val outageHours: Int) {
    companion object {
        private fun selection(plan: RoutePlan): String? {
            if (plan.state != RoutePlanState.ACTIVE || !plan.isReadyForTrip) return null
            val site = plan.nextStop?.stationId ?: return null
            val window = plan.windows.singleOrNull { it.selectedStationId == site } ?: return null
            return site.takeIf { site.matches(Regex("site-[1-9][0-9]*")) &&
                plan.selectedStopIds.firstOrNull() == site &&
                plan.rawStations.count { it.stationId == site } == 1 &&
                plan.stopSelections.count { it.stationId == site } == 1 &&
                window.candidateStationIds.count { it == site } == 1 }
        }

        fun fetch(plan: RoutePlan, owner: String, order: String, request: String,
                  current: () -> Pair<RoutePlan, String>,
                  confirm: (List<String>) -> Boolean,
                  service: (List<String>) -> List<String>): TripHistory? {
            val site = selection(plan) ?: return null
            fun stillSelected(): Boolean {
                val (now, account) = current()
                return owner == account && plan.id == now.id && plan.updatedAtEpochMs == now.updatedAtEpochMs &&
                    selection(now) == site
            }
            if (!stillSelected()) return null
            var result: TripHistory? = null
            var candidate: List<String>? = null
            val client = WoladenClient { fields ->
                val key = fields.drop(1)
                val scoped = key + site
                val reply = service(listOf("history") + scoped)
                // Fixed 28 days ending at Berlin midnight on Dec 27. Require 80% coverage.
                if (reply.size != 12 || reply.take(6) != listOf("28d-20261227") + scoped ||
                    reply[8] !in listOf("trial", "subscribed") ||
                    reply[6] !in listOf(reply[8], "duplicate")) return@WoladenClient emptyList()
                val number = reply[7].toLongOrNull()?.takeIf { it > 0 && it.toString() == reply[7] }
                    ?: return@WoladenClient emptyList()
                val observed = reply[9].toIntOrNull()?.takeIf { it in 538..672 && it.toString() == reply[9] }
                    ?: return@WoladenClient emptyList()
                val busy = reply[10].toIntOrNull()?.takeIf { it in 0..observed && it.toString() == reply[10] }
                    ?: return@WoladenClient emptyList()
                val down = reply[11].toIntOrNull()?.takeIf { it in 0..(observed - busy) && it.toString() == reply[11] }
                    ?: return@WoladenClient emptyList()
                candidate = reply.toList()
                result = TripHistory(site, number, reply[8], observed, busy, down)
                listOf("decision") + key + reply[6]
            }
            val decision = client.process(listOf("lookup", owner, order, request, "1", "1", "1"))
            val body = candidate ?: return null
            return result?.takeIf { decision in listOf("trial", "subscribed", "duplicate") &&
                stillSelected() && confirm(body) && stillSelected() }
        }
    }
}
