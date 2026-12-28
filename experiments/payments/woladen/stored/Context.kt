// JVM-only test double. No disk, device, broadcasts or Android runtime.
package android.content

class Context(val disk: Memory) {
    companion object { const val MODE_PRIVATE = 0 }
    val applicationContext get() = this
    fun getString(id: Int): String = error("Unexpected UI string $id")
    fun getSharedPreferences(name: String, mode: Int): Memory {
        check(name == "woladen.trip" && mode == MODE_PRIVATE)
        return disk
    }
}

class Memory(private val values: MutableMap<String, String?>) {
    // Negative control. A second counter sees the same map but publishes
    // none of its changes to readers of this instance.
    fun separateCounter() = Memory(values)
    fun snapshot() = values.toMap()

    var generation = 0
        private set
    fun getString(key: String, other: String?): String? = values.getOrDefault(key, other)
    fun getStringSet(key: String, other: Set<String>?): Set<String>? {
        check(key == "providerNames.v1")
        return other
    }
    fun edit() = Editor()
    inner class Editor {
        private val writes = mutableMapOf<String, String?>()
        fun putString(key: String, value: String?) = apply { writes[key] = value }
        fun putStringSet(key: String, value: Set<String>): Editor = error("Unexpected set $key of size ${value.size}")
        fun apply() {
            check(writes.keys == setOf("plans.v1","mode.v1","activePlanId.v1"))
            values.putAll(writes)
            generation++
        }
    }
}
