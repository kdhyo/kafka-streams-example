plugins {
    id("org.gradle.toolchains.foojay-resolver-convention") version "0.8.0"
}
rootProject.name = "kafka-streams-example"
include(
    ":temp-consumer",
    ":temp-producer",
    ":temp-streams",
    "temp-protobuf"
)
