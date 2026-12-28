import Foundation

@main
struct WoladenConsole {
    static func main() {
        func service(_ request: [String]) -> [String] {
            print(request.joined(separator: "\t"))
            fflush(nil)
            return readLine()?.components(separatedBy: "\t") ?? []
        }

        var client = WoladenClient(service: service)
        while let line = readLine() {
            if line == "reinstall" { client = WoladenClient(service: service); print("ok") }
            else { print(client.process(line.components(separatedBy: "\t"))) }
            fflush(nil)
        }
    }
}
