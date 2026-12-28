// Desktop verification of the same compiled replay with the exact packaged assets.
package lab.woladen

import java.util.zip.ZipFile

fun main(args: Array<String>) {
    ZipFile(args.single()).use { archive ->
        val count = Replay.run { name -> archive.getInputStream(archive.getEntry("assets/$name")) }
        println("verified $count")
    }
}
