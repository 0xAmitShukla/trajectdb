package ai.futureagi.trajectdb

import java.nio.file.Files
import java.nio.file.Path

private fun req(cond: Boolean, msg: String) {
    if (!cond) {
        throw AssertionError("KOTLIN_JNI_FAIL: $msg")
    }
}

private inline fun reqThrows(msg: String, block: () -> Unit) {
    var threw = false
    try {
        block()
    } catch (_: TrajectEdgeException) {
        threw = true
    }
    if (!threw) {
        throw AssertionError("KOTLIN_JNI_FAIL (expected TrajectEdgeException): $msg")
    }
}

private fun deleteTree(root: Path) {
    if (!Files.exists(root)) return
    Files.walk(root).use { stream ->
        stream.sorted(Comparator.reverseOrder()).forEach { Files.deleteIfExists(it) }
    }
}

fun main() {
    val ver = TrajectEdge.version()
    req(ver.isNotBlank(), "version() must be non-blank")

    val tmpDir = Files.createTempDirectory("traject_kotlin_jni_test")
    try {
        // 1. Op-hijack payloads to ingestSpan and applySyncDelta must be rejected
        //    and must never execute save_file.
        val pwnIngest = tmpDir.resolve("pwn_ingest.tedge")
        val pwnDelta = tmpDir.resolve("pwn_delta.tedge")
        TrajectEdge.open().use { db ->
            val ingestHijack = """{"ok":true},"op":"save_file","path":"${pwnIngest.toAbsolutePath()}""""
            reqThrows("ingestSpan must reject op-hijack payload") {
                db.ingestSpan(ingestHijack)
            }
            req(!Files.exists(pwnIngest), "ingestSpan op-hijack must not create $pwnIngest")

            val deltaHijack = """{"ok":true},"op":"save_file","path":"${pwnDelta.toAbsolutePath()}""""
            reqThrows("applySyncDelta must reject op-hijack payload") {
                db.applySyncDelta(deltaHijack)
            }
            req(!Files.exists(pwnDelta), "applySyncDelta op-hijack must not create $pwnDelta")

            // Verify valid span ingestion still works via nativeIngestSpan.
            val validSpan = """{"trace_id":"0123456789abcdef0123456789abcdef","name":"kt_span","kind":"LLM"}"""
            val ingRes = db.ingestSpan(validSpan)
            req(ingRes.isNotBlank(), "valid ingestSpan must return JSON response")
        }

        // 2. NaN and Infinity floats/doubles must throw TrajectEdgeException.
        TrajectEdge.open().use { db ->
            for (badFloat in floatArrayOf(Float.NaN, Float.POSITIVE_INFINITY, Float.NEGATIVE_INFINITY)) {
                reqThrows("vectorAdd must reject $badFloat") {
                    db.vectorAdd("v1", floatArrayOf(1.0f, badFloat))
                }
                reqThrows("vectorSearch must reject $badFloat") {
                    db.vectorSearch(floatArrayOf(badFloat, 1.0f))
                }
                reqThrows("hybridSearch must reject $badFloat") {
                    db.hybridSearch("hello", vector = floatArrayOf(badFloat, 0.5f))
                }
                reqThrows("remember importance must reject $badFloat") {
                    db.remember("m1", "u1", "fact", importance = badFloat)
                }
                reqThrows("remember embedding must reject $badFloat") {
                    db.remember("m2", "u1", "fact", embedding = floatArrayOf(badFloat, 0.2f))
                }
                reqThrows("recall vector must reject $badFloat") {
                    db.recall("u1", "fact", vector = floatArrayOf(badFloat, 0.2f))
                }
            }

            db.flightRecorderInit()
            for (badDouble in doubleArrayOf(Double.NaN, Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY)) {
                reqThrows("recordTelemetryFrame metrics must reject $badDouble") {
                    db.recordTelemetryFrame(
                        timestampMs = 1_700_000_000_000L,
                        modality = "imu",
                        payloadText = "ok",
                        metrics = mapOf("accel_z" to badDouble),
                    )
                }
            }
        }

        // 3. openEncrypted takes a raw ByteArray key and persists across reopen.
        val encPath = tmpDir.resolve("enc_store.tedge").toAbsolutePath().toString()
        val key = ByteArray(32) { i -> (i + 1).toByte() }
        val wrongKey = ByteArray(32) { i -> (i + 2).toByte() }
        TrajectEdge.openEncrypted(encPath, key).use { db ->
            req(db.isEncrypted(), "openEncrypted store must report isEncrypted() == true")
            db.ingestSpan("""{"trace_id":"aabbccddeeff00112233445566778899","name":"enc_span","kind":"LLM"}""")
            db.flushWal()
        }
        reqThrows("openEncrypted with wrong ByteArray key must fail") {
            TrajectEdge.openEncrypted(encPath, wrongKey).close()
        }
        TrajectEdge.openEncrypted(encPath, key).use { db ->
            req(db.isEncrypted(), "reopened encrypted store must report isEncrypted() == true")
            val q = db.querySql("SELECT name FROM spans")
            req(q.contains("enc_span"), "reopened encrypted store must contain enc_span, got: $q")
        }

        // 4. Snapshot + vector search round-trip exercises pure-Kotlin JSON parser and Base64.
        TrajectEdge.open().use { db ->
            db.vectorAdd("doc1", floatArrayOf(1.0f, 0.0f, 0.0f, 0.0f), text = "alpha")
            db.vectorAdd("doc2", floatArrayOf(0.0f, 1.0f, 0.0f, 0.0f), text = "beta")
            val hits = db.vectorSearch(floatArrayOf(1.0f, 0.0f, 0.0f, 0.0f), topK = 2)
            req(hits.isNotEmpty() && hits.first().id == "doc1", "expected doc1 top hit, got: $hits")

            val snap = db.saveSnapshot()
            req(snap.isNotEmpty(), "saveSnapshot must be non-empty")
            TrajectEdge.loadSnapshot(snap).use { restored ->
                val summary = restored.prollyRoot()
                req(summary.rootHash.isNotBlank(), "prollyRoot hash must be non-blank")
            }
        }
    } finally {
        deleteTree(tmpDir)
    }

    println("KOTLIN_JNI_E2E_OK")
}
