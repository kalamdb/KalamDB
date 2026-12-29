// swift-tools-version: 5.9
import PackageDescription

let package = Package(
    name: "kalam_link",
    platforms: [.iOS(.v13)],
    products: [.library(name: "kalam-link", targets: ["kalam_link"])],
    targets: [
        .binaryTarget(
            name: "kalam_link_dart",
            path: "kalam_link_dart.xcframework"
        ),
        .target(
            name: "kalam_link",
            dependencies: ["kalam_link_dart"],
            // Dart FFI resolves the Rust entry points at runtime.
            linkerSettings: [.unsafeFlags(["-Xlinker", "-u", "-Xlinker", "_frb_get_rust_content_hash"])]
        ),
    ]
)
