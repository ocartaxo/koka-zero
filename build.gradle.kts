import org.gradle.api.tasks.bundling.AbstractArchiveTask
import org.gradle.api.tasks.bundling.Compression

plugins {
    alias(libs.plugins.kotlin.jvm)
    alias(libs.plugins.kover)
    application
    idea
}

group = "br.com.ocartaxo"

val configuredVersion = providers.gradleProperty("version").orNull
    ?.trim()
    ?.ifBlank { null }
    ?: "0.1.0-SNAPSHOT"

version = providers.gradleProperty("releaseVersion").orNull
    ?.trim()
    ?.removePrefix("v")
    ?.ifBlank { null }
    ?: configuredVersion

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
    applicationName = "koka-zero"
    mainClass.set("br.com.ocartaxo.kokazero.AppKt")
}

distributions {
    main {
        contents {
            from("LICENSE", "README.md")
        }
    }
}

tasks.startScripts {
    doLast {
        val marker = "# Determine the Java command to use to start the JVM."
        val text = unixScript.readText()
        check(text.contains(marker)) {
            "Expected marker '$marker' in generated Unix start script: $unixScript"
        }
        val embeddedJreDiscovery = """
            $marker
            if [ -z "${'$'}JAVA_HOME" ] && [ -x "${'$'}APP_HOME/jre/bin/java" ] ; then
                JAVA_HOME="${'$'}APP_HOME/jre"
            fi
        """.trimIndent()
        unixScript.writeText(text.replaceFirst(marker, embeddedJreDiscovery))
    }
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

tasks.installDist {
    doLast {
        destinationDir.walkTopDown().forEach { entry ->
            entry.setReadable(true, false)
            if (entry.isDirectory || (entry.parentFile?.name == "bin" && !entry.name.endsWith(".bat"))) {
                entry.setExecutable(true, false)
            }
        }
    }
}

tasks.withType<AbstractArchiveTask>().configureEach {
    isPreserveFileTimestamps = false
    isReproducibleFileOrder = true
    dirPermissions {
        unix("rwxr-xr-x")
    }
    eachFile {
        permissions {
            if (relativePath.segments.contains("bin") && !name.endsWith(".bat")) {
                unix("rwxr-xr-x")
            } else {
                unix("rw-r--r--")
            }
        }
    }
}

tasks.test {
    useJUnitPlatform()
    testLogging {
        events("failed", "skipped")
    }
}
