// Compare every outgoing request before supplying its precomputed synthetic reply.
package lab.woladen

import java.io.InputStream

object Replay {
    private val suites = mapOf("holiday" to 99, "boundaries" to 3876, "challenges" to 90,
                               "linked" to 18, "clock" to 23)

    fun run(open: (String) -> InputStream): Int {
        var count = 0
        for ((key, size) in suites) {
            val inputs = open("$key.in").bufferedReader().use { it.readLines() }
            val outputs = open("$key.out").bufferedReader().use { it.readLines() }
            check(inputs.size == size && outputs.size == size)
            var cursor = 0
            fun compare(value: String) {
                check(cursor < size && outputs[cursor] == value) { "$key response $cursor" }
                cursor++
            }
            fun service(fields: List<String>): List<String> {
                compare(fields.joinToString("\t"))
                check(cursor < size)
                return inputs[cursor].split('\t')
            }
            var client = WoladenClient(::service)
            while (cursor < size) {
                val line = inputs[cursor]
                if (line == "reinstall") {
                    client = WoladenClient(::service)
                    compare("ok")
                } else {
                    val result = client.process(line.split('\t'))
                    compare(result)
                }
            }
            count += cursor
        }
        return count
    }
}
