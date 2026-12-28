package lab.woladen

import android.app.Activity
import android.app.Instrumentation
import android.os.Bundle

open class Runner : Instrumentation() {
    protected open fun replay(): Int = Replay.run { name -> targetContext.assets.open(name) }

    override fun onCreate(arguments: Bundle?) {
        super.onCreate(arguments)
        start()
    }

    override fun onStart() {
        val result = Bundle()
        val code = try {
            val count = replay()
            result.putInt("responses", count)
            Activity.RESULT_OK
        } catch (_: Exception) {
            result.putString("failure", "Review the local fixture")
            Activity.RESULT_CANCELED
        }
        finish(code, result)
    }
}
