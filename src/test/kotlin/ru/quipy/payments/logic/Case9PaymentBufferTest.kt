package ru.quipy.payments.logic

import io.micrometer.core.instrument.simple.SimpleMeterRegistry
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import java.util.concurrent.CountDownLatch
import java.util.concurrent.CompletableFuture
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean

class Case9PaymentBufferTest {
    @Test
    fun `async payments share a platform worker and keep their slots until completion`() {
        val registry = SimpleMeterRegistry()
        val buffer = PaymentBuffer(1, 2, registry, maxPending = 2)
        val started = CountDownLatch(2)
        val allPlatform = AtomicBoolean(true)
        val completions = List(2) { CompletableFuture<Unit>() }
        val replacementStarted = CountDownLatch(1)
        try {
            completions.forEach { completion ->
                buffer.submitAsync(Long.MAX_VALUE) {
                    if (Thread.currentThread().isVirtual) allPlatform.set(false)
                    started.countDown()
                    completion
                }
            }
            assertTrue(started.await(2, TimeUnit.SECONDS))
            assertTrue(allPlatform.get())
            assertEquals(2.0, registry.get("payment.buffer.pending").gauge().value())
            assertEquals(0.0, registry.get("payment.buffer.tasks").tag("outcome", "completed").counter().count())
            assertThrows(PaymentBufferFull::class.java) { buffer.submit(Long.MAX_VALUE) {} }
            completions.first().complete(Unit)
            buffer.submit(Long.MAX_VALUE) { replacementStarted.countDown() }
            assertTrue(replacementStarted.await(2, TimeUnit.SECONDS))
        } finally {
            completions.forEach { it.complete(Unit) }
            buffer.close()
        }
        assertEquals(0.0, registry.get("payment.buffer.pending").gauge().value())
        assertEquals(3.0, registry.get("payment.buffer.tasks").tag("outcome", "completed").counter().count())
    }

    @Test
    fun `an async failure releases its slot and is counted as a failure`() {
        val registry = SimpleMeterRegistry()
        val buffer = PaymentBuffer(1, 1, registry, maxPending = 1)
        try {
            buffer.submitAsync(Long.MAX_VALUE) { CompletableFuture.failedFuture(IllegalStateException("failed")) }
        } finally {
            buffer.close()
        }
        assertEquals(0.0, registry.get("payment.buffer.pending").gauge().value())
        assertEquals(1.0, registry.get("payment.buffer.tasks").tag("outcome", "failed").counter().count())
    }

    @Test
    fun `a full platform queue rejects without leaking a pending slot`() {
        val registry = SimpleMeterRegistry()
        val buffer = PaymentBuffer(1, 1, registry, maxPending = 3)
        val started = CountDownLatch(1)
        val release = CountDownLatch(1)
        try {
            buffer.submit(Long.MAX_VALUE) {
                started.countDown()
                release.await(5, TimeUnit.SECONDS)
            }
            assertTrue(started.await(2, TimeUnit.SECONDS))
            buffer.submit(Long.MAX_VALUE) {}
            assertEquals(1.0, registry.get("payment.buffer.active").gauge().value())
            assertEquals(1.0, registry.get("payment.buffer.queued").gauge().value())
            assertThrows(PaymentBufferFull::class.java) { buffer.submit(Long.MAX_VALUE) {} }
            assertEquals(2.0, registry.get("payment.buffer.pending").gauge().value())
            assertEquals(1.0, registry.get("payment.buffer.rejected").counter().count())
        } finally {
            release.countDown()
            buffer.close()
        }
        assertEquals(0.0, registry.get("payment.buffer.pending").gauge().value())
        assertEquals(2.0, registry.get("payment.buffer.tasks").tag("outcome", "completed").counter().count())
        assertThrows(PaymentBufferUnavailable::class.java) { buffer.submit(Long.MAX_VALUE) {} }
    }

    @Test
    fun `a failed submission releases its pending slot`() {
        val registry = SimpleMeterRegistry()
        val buffer = PaymentBuffer(1, 1, registry, maxPending = 1)
        try {
            buffer.submit(Long.MAX_VALUE) { error("provider failure") }
        } finally {
            buffer.close()
        }
        assertEquals(0.0, registry.get("payment.buffer.pending").gauge().value())
        assertEquals(1.0, registry.get("payment.buffer.tasks").tag("outcome", "failed").counter().count())
    }
}
