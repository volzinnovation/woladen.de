package lab.woladen

private fun service(request: List<String>): List<String> {
    println(request.joinToString("\t"))
    return readLine()?.split('\t') ?: emptyList()
}

fun main() {
    var client = WoladenClient(::service)
    while (true) {
        val line = readLine() ?: break
        if (line == "reinstall") {
            client = WoladenClient(::service)
            println("ok")
        } else println(client.process(line.split('\t')))
    }
}
