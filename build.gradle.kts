plugins {
    alias(libs.plugins.kotlin.jvm)
    application
    idea
}

group = "br.com.ocartaxo"
version = "0.1.0-SNAPSHOT"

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
    runtimeOnly(libs.logback.classic)

    testImplementation(libs.kotlin.test.junit5)
    testImplementation(libs.junit.jupiter)
    testImplementation(libs.kotlinx.coroutines.test)
    testRuntimeOnly(libs.junit.platform.launcher)
}

application {
    mainClass.set("br.com.ocartaxo.kokazero.AppKt")
}

tasks.test {
    useJUnitPlatform()
}
