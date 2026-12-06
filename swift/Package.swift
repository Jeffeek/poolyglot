// swift-tools-version: 6.0
//
// `connpool` — the Swift member of poolyglot: one pooling model implemented per language, kept
// API-parallel. The library is dependency-free (standard library + Foundation only); the
// blocking `ConnectionPool` and the async `AsyncConnectionPool` are parallel implementations of
// the same model.
import PackageDescription

let package = Package(
    name: "ConnPool",
    platforms: [
        .macOS(.v13), .iOS(.v16), .tvOS(.v16), .watchOS(.v9),
    ],
    products: [
        .library(name: "ConnPool", targets: ["ConnPool"]),
    ],
    targets: [
        .target(
            name: "ConnPool",
            swiftSettings: [.swiftLanguageMode(.v6)]
        ),
        .executableTarget(
            name: "ConnPoolExample",
            dependencies: ["ConnPool"],
            path: "Examples",
            swiftSettings: [.swiftLanguageMode(.v6)]
        ),
        .testTarget(
            name: "ConnPoolTests",
            dependencies: ["ConnPool"],
            swiftSettings: [.swiftLanguageMode(.v6)]
        ),
        .executableTarget(
            name: "ConnPoolFuzz",
            dependencies: ["ConnPool"],
            path: "fuzz",
            exclude: ["README.md"],
            swiftSettings: [.swiftLanguageMode(.v6)]
        ),
    ]
)
