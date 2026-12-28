package lab.woladen

import java.io.InputStream

class RouteRunner : Runner() {
    override fun replay(): Int = RouteReplay.run { targetContext.assets.open(it) }
}

object RouteReplay {
    fun run(open: (String) -> InputStream): Int {
        val basic = Replay.run(open)
        val inputs = open("drive.in").bufferedReader().use { it.readLines() }
        val outputs = open("drive.out").bufferedReader().use { it.readLines() }
        check(inputs.isNotEmpty() && inputs.size == outputs.size)
        var sent = 0
        var seen = 0
        replayDrive({
            check(sent == seen) { "Missing response before drive input $sent" }
            if (sent == inputs.size) null else inputs[sent++]
        }, { value ->
            check(sent == seen + 1 && outputs[seen] == value) { "drive response $seen" }
            seen++
        })
        check(seen == outputs.size)
        return basic + seen
    }
}
