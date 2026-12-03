package br.com.ocartaxo.kokazero

import kotlinx.coroutines.test.runTest
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.nio.file.Files
import java.nio.file.Path
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue

class AppTest {

    @Test
    fun `bootstraps broker application lifecycle with structured coroutine scope and shuts down cleanly`(
        @TempDir tempDir: Path,
    ) = runTest {
        val propsFile = tempDir.resolve("server.properties")
        val logDir = tempDir.resolve("broker-data")
        Files.writeString(
            propsFile,
            """
            broker.id=3
            port=0
            log.dirs=$logDir
            flush.on.produce=true
            """.trimIndent(),
        )

        val runtime = BrokerRuntime.bootstrap(
            args = arrayOf("--config", propsFile.toString()),
            env = emptyMap(),
        )

        assertEquals(3, runtime.config.brokerId)
        assertEquals(0, runtime.config.port)
        assertEquals(logDir.normalize(), runtime.config.logDir)
        assertTrue(runtime.config.flushOnProduce)
        assertTrue(runtime.isActive)
        assertTrue(Files.isDirectory(logDir))

        runtime.shutdown()
        assertFalse(runtime.isActive)
    }
}
