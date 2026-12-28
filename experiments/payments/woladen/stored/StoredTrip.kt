package lab.woladen

import android.content.Context
import android.content.Memory
import de.woladen.android.model.RoutePlanState
import de.woladen.android.model.WoladenMode
import de.woladen.android.store.TripJson
import de.woladen.android.store.TripStore

private fun open(context: Context) = StoreSession(TripStore(context)) { context.disk.generation }

private fun checkInvalid() {
    val route = drive()
    val single = TripJson.encodePlans(listOf(route))
    for ((id, plans) in listOf(null to single, "other" to single, route.id to "{",
            route.id to TripJson.encodePlans(listOf(route, route)))) {
        val context = Context(Memory(mutableMapOf("plans.v1" to plans,
            "activePlanId.v1" to id, "mode.v1" to "TRIP")))
        val report = open(context).request("lookup-1", { error("Unexpected confirmation") },
            { error("Unexpected request") })
        check(report == null && context.disk.generation == 0)
    }
}

private class Replay {
    private val plan = drive()
    private val saved = TripJson.encodePlans(listOf(plan.copy(state = RoutePlanState.DRAFT)))
    private val context = Context(Memory(mutableMapOf("plans.v1" to saved)))
    private var screen = open(context)

    private fun skipAndRestore(shared: Boolean) {
        val disk = context.disk
        val writer = if (shared) disk else disk.separateCounter()
        val before = disk.snapshot()
        val counter = disk.generation
        val active = screen.store.activePlan
        check(active?.nextStop?.stationId == "site-1")
        val editor = TripStore(Context(writer))
        check(editor.skipNextStop())
        check(TripStore(context).activePlan?.nextStop?.stationId == "site-2")
        check(screen.store.activePlan == active && disk.snapshot() != before)
        // Inject an exact restoration through the same writer. This is
        // a test operation, not a feature offered by the trip planner.
        val edit = writer.edit()
        for ((key,value) in before) edit.putString(key,value)
        edit.apply()
        check(disk.snapshot() == before && TripStore(context).activePlan == active)
        check(disk.generation == counter + if (shared) 2 else 0)
    }

    fun handle(command: String): String {
        val store = screen.store
        when (command) {
            "activate" -> {
                check(!store.activate("other"))
                check(store.activate(plan.id))
            }
            "reopen" -> Unit
            else -> {
                val (key, whenToChange, action) = command.split('\t')
                fun interrupt(phase: String) {
                    if (whenToChange != phase) return
                    when (action) {
                        "restored" -> skipAndRestore(true)
                        "unobserved" -> skipAndRestore(false)
                        "leave" -> store.leaveTripMode()
                        "return" -> {
                            store.leaveTripMode()
                            store.toggleMode()
                            check(store.mode == WoladenMode.TRIP)
                        }
                        "external" -> {
                            val original = store.activePlan
                            TripStore(context).leaveTripMode()
                            check(store.mode == WoladenMode.TRIP && store.activePlan == original)
                        }
                        "skip" -> check(store.skipNextStop())
                        "end" -> store.endTrip(markCompleted = true)
                        else -> error("Unknown operation")
                    }
                }
                fun exchange(fields: List<String>): List<String> {
                    println(fields.joinToString("\t"))
                    return readln().split('\t')
                }
                val result = screen.request(key, { fields ->
                    val approved = exchange(listOf("confirm") + fields) == listOf("current") + fields
                    interrupt("confirmation")
                    approved
                }) { fields ->
                    val reply = exchange(fields)
                    interrupt("service")
                    reply
                }
                return result?.run { listOf(site,receipt,basis,observedHours,busyHours,outageHours)
                    .joinToString("\t") } ?: "hidden"
            }
        }
        screen = open(context)
        val reopened = screen.store
        return listOf(reopened.mode, reopened.activePlan?.nextStop?.stationId ?: "-",
            reopened.plans.single().state).joinToString("\t")
    }
}

fun main() {
    checkInvalid()
    var replay = Replay()
    while (true) {
        val command = readlnOrNull() ?: return
        if (command == "start") replay = Replay()
        println(replay.handle(if (command == "start") "reopen" else command))
    }
}
