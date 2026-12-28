package lab.woladen

import java.util.zip.ZipFile

fun main(args: Array<String>) {
    ZipFile(args.single()).use { archive ->
        val count = RouteReplay.run { name -> archive.getInputStream(archive.getEntry("assets/$name")) }
        println("verified $count")
    }
}
