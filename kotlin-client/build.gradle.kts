plugins {
    kotlin("jvm") version "2.5.0"
    kotlin("plugin.serialization") version "2.5.0"
    // ENH-054: JaCoCo (bundled with Gradle, unlike Kover which breaks on
    // KotlinWithJavaCompilation) produces the XML line-coverage report the
    // in_memory engine floor check parses. Local coverage leg only —
    // `gradlew test` alone is untouched, see Makefile coverage-kotlin.
    id("jacoco")
}

// Pin the JaCoCo agent to a version published on Maven Central: the Gradle
// distribution's bundled default (0.8.15 at this wrapper) is no longer
// resolvable there, which fails every fresh CI checkout at `Task :test` while
// machines with a warm ~/.gradle cache keep passing. Local coverage leg only.
jacoco {
    toolVersion = "0.8.12"
}

group = "dev.parrtdb"
version = "1.0.0"

repositories { mavenCentral() }

dependencies {
    implementation("org.jetbrains.kotlinx:kotlinx-serialization-json:1.13.0")
    implementation("org.jetbrains.kotlinx:kotlinx-coroutines-core:1.11.0")
    // Optional: only OkHttpTransport needs it; Android apps add okhttp themselves.
    compileOnly("com.squareup.okhttp3:okhttp:5.5.1")
    testImplementation("com.squareup.okhttp3:okhttp:5.5.1")
    testImplementation(kotlin("test"))
    testImplementation("org.jetbrains.kotlinx:kotlinx-coroutines-test:1.11.0")
}

// Bytecode target 17 keeps the artifact consumable from Android (AGP 8+) and any
// JDK 17+ host; the build itself runs on whatever JDK is installed.
kotlin {
    compilerOptions {
        jvmTarget.set(org.jetbrains.kotlin.gradle.dsl.JvmTarget.JVM_17)
        allWarningsAsErrors.set(true)
    }
}
java { sourceCompatibility = JavaVersion.VERSION_17; targetCompatibility = JavaVersion.VERSION_17 }

tasks.test {
    // JDK platform classes may use newer bytecode than the SDK's Java 17 target.
    extensions.configure<org.gradle.testing.jacoco.plugins.JacocoTaskExtension> {
        excludes = listOf("sun.*")
    }
    inputs.dir(rootProject.file("../wire-corpus/spec"))
    useJUnitPlatform()
    testLogging { events("failed", "skipped"); showStandardStreams = false }
}

// ENH-054: the local coverage-kotlin Makefile leg runs this target (it depends
// on test, so plain `gradlew test` stays untouched).
tasks.jacocoTestReport {
    dependsOn(tasks.test)
    reports { xml.required.set(true) }
}
