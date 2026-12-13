package io.github.kdroidfilter.seforim.magicindexer

import app.cash.sqldelight.driver.jdbc.sqlite.JdbcSqliteDriver
import io.github.kdroidfilter.seforim.magicindexer.db.Database
import io.github.kdroidfilter.seforim.magicindexer.db.DatabaseQueries
import io.github.kdroidfilter.seforim.magicindexer.model.LexicalEntry
import java.nio.file.Files
import java.sql.SQLException
import java.util.Properties
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertNull
import kotlin.test.assertTrue

class LexicalBatchWriterTest {
    @Test
    fun entryFailureRollsBackTheWholeBatchAndCanBeResumed() = withDatabase { driver, queries ->
        commitLexicalBatch(queries, 2, listOf(100), listOf(entry("existing")))
        driver.execute(
            null,
            "CREATE TRIGGER reject_variant BEFORE INSERT ON variant " +
                "WHEN NEW.value = 'reject' BEGIN SELECT RAISE(ABORT, 'injected entry failure'); END",
            0,
        )
        val entries = listOf(entry("first"), entry("second", "reject"))
        val failure = assertFailsWith<SQLException> {
            commitLexicalBatch(queries, 1, listOf(10, 11), entries)
        }
        assertTrue(failure.message.orEmpty().contains("injected entry failure"))
        assertNull(queries.selectBaseByValue("first").executeAsOneOrNull())
        assertNull(queries.selectSurfaceByValue("second").executeAsOneOrNull())
        assertTrue(queries.selectProcessedLineIds(listOf(10, 11)).executeAsList().isEmpty())
        assertEquals(listOf(100L), queries.selectProcessedLineIds(listOf(100)).executeAsList())
        assertEquals("existing", queries.selectSurfaceByValue("existing").executeAsOne().value_)

        driver.execute(null, "DROP TRIGGER reject_variant", 0)
        commitLexicalBatch(queries, 1, listOf(10, 11), entries)
        assertEquals(setOf(10L, 11L), queries.selectProcessedLineIds(listOf(10, 11)).executeAsList().toSet())
        assertEquals("first", queries.selectSurfaceByValue("first").executeAsOne().value_)
        assertEquals("second", queries.selectSurfaceByValue("second").executeAsOne().value_)
    }

    @Test
    fun markerFailureRollsBackEntriesAndEarlierMarkers() = withDatabase { driver, queries ->
        driver.execute(
            null,
            "CREATE TRIGGER reject_marker BEFORE INSERT ON processed_lines " +
                "WHEN NEW.line_id = 11 BEGIN SELECT RAISE(ABORT, 'injected marker failure'); END",
            0,
        )
        val failure = assertFailsWith<SQLException> {
            commitLexicalBatch(queries, 1, listOf(10, 11), listOf(entry("first")))
        }
        assertTrue(failure.message.orEmpty().contains("injected marker failure"))
        assertNull(queries.selectBaseByValue("first").executeAsOneOrNull())
        assertTrue(queries.selectProcessedLineIds(listOf(10, 11)).executeAsList().isEmpty())
        driver.execute(null, "DROP TRIGGER reject_marker", 0)
        commitLexicalBatch(queries, 1, listOf(10, 11), listOf(entry("first")))
        assertEquals(2L, queries.countProcessedLinesForBook(1).executeAsOne())
    }

    @Test
    fun fileDatabaseRollbackAndResumeSurviveReopeningTheDriver() {
        val path = Files.createTempFile("lexical-batch-", ".db")
        val url = "jdbc:sqlite:${path.toAbsolutePath()}"
        try {
            // A file URL exercises the production thread-local connection manager.
            withDatabase(url) { driver, queries ->
                commitLexicalBatch(queries, 2, listOf(100), listOf(entry("existing")))
                driver.execute(
                    null,
                    "CREATE TRIGGER reject_marker BEFORE INSERT ON processed_lines " +
                        "WHEN NEW.line_id = 11 BEGIN SELECT RAISE(ABORT, 'injected marker failure'); END",
                    0,
                )
                val failure = assertFailsWith<SQLException> {
                    commitLexicalBatch(queries, 1, listOf(10, 11), listOf(entry("first")))
                }
                assertTrue(failure.message.orEmpty().contains("injected marker failure"))
            }

            withDatabase(url) { driver, queries ->
                assertNull(queries.selectBaseByValue("first").executeAsOneOrNull())
                assertNull(queries.selectSurfaceByValue("first").executeAsOneOrNull())
                assertNull(queries.selectVariantByValue("first-variant").executeAsOneOrNull())
                assertTrue(queries.selectProcessedLineIds(listOf(10, 11)).executeAsList().isEmpty())
                assertEquals(listOf(100L), queries.selectProcessedLineIds(listOf(100)).executeAsList())
                assertEquals("existing", queries.selectSurfaceByValue("existing").executeAsOne().value_)

                driver.execute(null, "DROP TRIGGER reject_marker", 0)
                commitLexicalBatch(queries, 1, listOf(10, 11), listOf(entry("first")))
            }

            withDatabase(url) { _, queries ->
                assertEquals(setOf(10L, 11L), queries.selectProcessedLineIds(listOf(10, 11)).executeAsList().toSet())
                val surface = queries.selectSurfaceByValue("first").executeAsOne()
                assertEquals("first", queries.selectBaseById(surface.base_id).executeAsOne().value_)
                assertEquals(listOf("first-variant"), queries.selectVariantsForSurface(surface.id).executeAsList().map { it.value_ })
                assertEquals(2L, queries.countProcessedLinesForBook(1).executeAsOne())
                assertEquals(1L, queries.countProcessedLinesForBook(2).executeAsOne())
            }
        } finally {
            Files.deleteIfExists(path)
        }
    }

    @Test
    fun pageLookupHandlesBoundedCollectionsWithoutLoadingOtherIds() = withDatabase { _, queries ->
        val ids = (0L until 1024L).filter { it % 2 == 0L }
        commitLexicalBatch(queries, 1, ids, emptyList())
        val page = (256L until 512L).toList()
        val result: List<Long> = queries.selectProcessedLineIds(page).executeAsList()
        assertEquals(page.filter { it % 2 == 0L }, result.sorted())
        assertTrue(queries.selectProcessedLineIds(emptyList()).executeAsList().isEmpty())
    }

    @Test
    fun successfulEmptyResultStillMarksTheBatchAndDuplicateWritesStayIdempotent() = withDatabase { _, queries ->
        commitLexicalBatch(queries, 1, listOf(10, 11), emptyList())
        commitLexicalBatch(queries, 1, listOf(10, 11), emptyList())
        assertEquals(2L, queries.countProcessedLinesForBook(1).executeAsOne())
    }

    private fun entry(value: String, variant: String = "$value-variant") =
        LexicalEntry(surface = value, base = value, variants = listOf(variant), notes = null)

    private fun withDatabase(
        url: String = JdbcSqliteDriver.IN_MEMORY,
        block: (JdbcSqliteDriver, DatabaseQueries) -> Unit,
    ) {
        // File drivers open a fresh connection per operation outside a transaction.
        val driver = JdbcSqliteDriver(url, Properties().apply { setProperty("foreign_keys", "true") })
        try {
            Database.Schema.create(driver)
            block(driver, Database(driver).databaseQueries)
        } finally {
            driver.close()
        }
    }
}
