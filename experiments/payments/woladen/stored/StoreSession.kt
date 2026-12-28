package lab.woladen

import de.woladen.android.model.WoladenMode
import de.woladen.android.store.TripStore

// Construct on reopening the store. A synchronous revision source is a test
// assumption. Do not infer this guarantee from Android preference callbacks.
internal class StoreSession(val store: TripStore, private val generation: () -> Int) {
    private val opened = generation()

    private fun selected() = store.activePlan?.takeIf { plan ->
        generation() == opened && store.mode == WoladenMode.TRIP &&
            store.plans.count { it.id == plan.id } == 1
    }

    fun request(key: String, confirm: (List<String>) -> Boolean,
                service: (List<String>) -> List<String>): TripHistory? {
        val plan = selected() ?: return null
        return TripHistory.fetch(plan, "user-2", "order-1", key, {
            selected()?.let { it to "user-2" } ?: (plan to "")
        }, confirm, service)
    }
}
