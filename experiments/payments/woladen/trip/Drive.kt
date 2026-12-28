package lab.woladen

import de.woladen.android.model.*
import java.util.UUID

internal fun drive(): RoutePlan {
    val route = TripRouteSnapshot(RouteEndpoint(0.0, 0.0, "Start"), RouteEndpoint(0.0, 0.0, "End"),
        650000, 23400, emptyList(), 0, RouteFilterPayload.from(FilterState()), 75.0)
    val settings = VehicleEnergySettings()
    val ids = listOf("site-1", "site-2")
    val stations = ids.zip(listOf(240000, 500000)).map { (id, position) ->
        TripStationSnapshot(id, "DE", "Fixture", "Example", "", "", 0.0, 0.0, 150.0,
            1, position, 0, AvailabilityStatus.FREE, 1, 1, "", null, null, null, "", false, false)
    }
    val windows = EnergyRoutePlanner.build(route.distanceM, stations, settings, 75.0)
    val plan = RoutePlan(UUID.randomUUID().toString(), "Fixture", route, settings, stations.reversed(),
        windows, emptyList(), RoutePlanState.ACTIVE, 0, 0).withDefaultSelections(0)
    check(plan.windows.map { it.selectedStationId } == ids)
    return plan
}

private fun RoutePlan.advance(state: TripStopState) =
    copy(stopSelections = listOf(stopSelections.first().copy(state = state), stopSelections.last()))

fun replayDrive(next: () -> String?, output: (String) -> Unit) {
    val baseline = drive()
    while (true) {
        val args = next()?.split('\t') ?: break
        if (args.size != 2) {
            output("hidden")
            continue
        }
        val (mode, request) = args
        val plan = with(baseline) {
            when (mode) {
                "retry" -> copy(id = "00000000-0000-4000-8000-000000000001")
                "second" -> advance(TripStopState.COMPLETED)
                "finished" -> copy(state = RoutePlanState.COMPLETED)
                "draft" -> copy(state = RoutePlanState.DRAFT)
                "duplicate" -> copy(rawStations = rawStations + rawStations.last())
                "conflict" -> copy(stopSelections = stopSelections + stopSelections.first())
                "unready" -> copy(windows = listOf(windows.first(), windows.last().copy(selectedStationId = null)))
                "different" -> copy(windows = listOf(windows.first().copy(selectedStationId = "site-2"), windows.last()))
                "first", "early", "switch", "moved", "revised", "replaced", "late-switch", "late-move" -> this
                else -> null
            }
        }
        if (plan == null) {
            output("hidden")
            continue
        }
        val captured = plan.toString()
        val attempt = if (mode == "retry") listOf(UUID.randomUUID().toString()) else emptyList()
        var latest: RoutePlan = plan
        var user = if (mode == "early") "user-3" else "user-2"
        val report = TripHistory.fetch(plan, "user-2", "order-1", request, { latest to user }, { body ->
            output((listOf("confirm") + attempt + body).joinToString("\t"))
            val accepted = next()?.split('\t')
            if (mode == "late-switch") user = "user-3"
            if (mode == "late-move") latest = plan.advance(TripStopState.COMPLETED)
            accepted == listOf("current") + attempt + body
        }) { fields ->
            output((fields + attempt).joinToString("\t"))
            val reply = next()?.split('\t') ?: emptyList()
            when (mode) {
                "switch" -> user = "user-3"
                "moved" -> latest = plan.advance(TripStopState.SKIPPED)
                "revised" -> latest = plan.copy(updatedAtEpochMs = 1000)
                "replaced" -> latest = drive()
            }
            when {
                mode != "retry" -> reply
                reply.size == 14 && reply.take(2) == listOf("report") + attempt &&
                    reply[8] == "duplicate" -> reply.drop(2)
                else -> emptyList()
            }
        }
        check(plan.toString() == captured && plan.nextStop?.availabilityStatus == AvailabilityStatus.FREE)
        output(report?.run { listOf(site, receipt, basis, observedHours, busyHours, outageHours).joinToString("\t") }
            ?: "hidden")
    }
}
