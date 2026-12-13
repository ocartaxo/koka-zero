import org.gradle.api.tasks.bundling.AbstractArchiveTask
import org.gradle.api.tasks.bundling.Compression

plugins {
    alias(libs.plugins.kotlin.jvm)
    alias(libs.plugins.kover)
    application
    idea
}

group = "br.com.ocartaxo"
version = providers.gradleProperty("releaseVersion").orNull
    ?.removePrefix("v")
    ?.ifBlank { null }
    ?: "0.1.0-SNAPSHOT"

repositories {
    mavenCentral()
}

kotlin {
    jvmToolchain(21)
    compilerOptions {
        freeCompilerArgs.add("-Xjsr305=strict")
    }
}

idea {
    module {
        sourceDirs.add(file("src/main/kotlin"))
        resourceDirs.add(file("src/main/resources"))
        testSources.from(file("src/test/kotlin"))
        testResources.from(file("src/test/resources"))
        excludeDirs.addAll(listOf(file(".gradle"), file("build")))
    }
}

dependencies {
    implementation(libs.kotlinx.coroutines.core)
    implementation(libs.ktor.network)
    implementation(libs.kotlin.logging)
    implementation(libs.snappy.java)
    implementation(libs.lz4.java)
    implementation(libs.zstd.jni)
    runtimeOnly(libs.logback.classic)

    testImplementation(libs.kotlin.test.junit5)
    testImplementation(libs.junit.jupiter)
    testImplementation(libs.kotlinx.coroutines.test)
    testRuntimeOnly(libs.junit.platform.launcher)
}

application {
    mainClass.set("br.com.ocartaxo.kokazero.AppKt")
}

tasks.jar {
    manifest {
        attributes(
            "Implementation-Title" to project.name,
            "Implementation-Version" to project.version,
            "Main-Class" to application.mainClass.get(),
        )
    }
}

tasks.distTar {
    compression = Compression.GZIP
    archiveExtension.set("tar.gz")
}

tasks.withType<AbstractArchiveTask>().configureEach {
    isPreserveFileTimestamps = false
    isReproducibleFileOrder = true
}

tasks.test {
    useJUnitPlatform()
    testLogging {
        events("failed", "skipped")
    }
}
