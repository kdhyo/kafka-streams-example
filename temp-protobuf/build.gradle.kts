plugins {
    id("com.google.protobuf") version "0.9.4"
    kotlin("jvm") version "1.9.25"
}

group = "com.example.temp"
version = "1.0-SNAPSHOT"

repositories {
    gradlePluginPortal()
    mavenCentral()
}

//val grpcVersion = "1.68.2"
val grpcVersion = "1.63.0"
val grpcKotlinVersion = "1.4.1"
//val protobufVersion = "4.29.0"
val protobufVersion = "3.25.3"

dependencies {
    implementation("io.grpc:grpc-protobuf:$grpcVersion")
    implementation("io.grpc:grpc-kotlin-stub:$grpcKotlinVersion")
    implementation("com.google.protobuf:protobuf-kotlin:$protobufVersion")

//    implementation("io.grpc:grpc-stub:$grpcVersion")
//    implementation("com.google.api.grpc:proto-google-common-protos:2.49.0")
//    implementation("com.google.protobuf:protobuf-java-util:$protobufVersion")
//
//
//    implementation("org.jetbrains.kotlin:kotlin-stdlib:1.9.25")
}

kotlin {
    jvmToolchain(21)
}

protobuf {
    protoc {
        artifact = "com.google.protobuf:protoc:$protobufVersion"
    }

    plugins {
        create("grpc") {
            artifact = "io.grpc:protoc-gen-grpc-java:$grpcVersion"
        }
        create("grpckt") {
            artifact = "io.grpc:protoc-gen-grpc-kotlin:$grpcKotlinVersion:jdk8@jar"
        }
    }

    generateProtoTasks {
        all().forEach {
            it.plugins {
                create("grpc")
                create("grpckt")
            }
            it.builtins {
                create("kotlin")
            }
        }
    }
}

sourceSets {
    main {
        java {
            srcDirs("build/generated/source/proto/main/grpc")
            srcDirs("build/generated/source/proto/main/kotlin")
        }
    }
}

tasks.named<Jar>("jar") {
    duplicatesStrategy = DuplicatesStrategy.EXCLUDE
}
