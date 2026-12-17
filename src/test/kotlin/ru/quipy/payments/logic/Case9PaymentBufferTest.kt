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
    fun `an async payment keeps its slot until the returned future finishes`() {
        val registry = SimpleMeterRegistry()
        val buffer = PaymentBuffer(1, 1, registry, virtualThreadsEnabled = true, maxPending = 1)
        val started = CountDownLatch(1)
        val completion = CompletableFuture<Unit>()
        try {
            buffer.submitAsync(Long.MAX_VALUE) {
                started.countDown()
                completion
            }
            assertTrue(started.await(2, TimeUnit.SECONDS))
            assertEquals(1.0, registry.get("payment.buffer.pending").gauge().value())
            assertEquals(1.0, registry.get("payment.buffer.active").gauge().value())
            assertEquals(0.0, registry.get("payment.buffer.tasks").tag("outcome", "completed").counter().count())
            assertThrows(PaymentBufferFull::class.java) { buffer.submit(Long.MAX_VALUE) {} }
        } finally {
            completion.complete(Unit)
            buffer.close()
        }
        assertEquals(0.0, registry.get("payment.buffer.pending").gauge().value())
        assertEquals(1.0, registry.get("payment.buffer.tasks").tag("outcome", "completed").counter().count())
    }

    @Test
    fun `an async failure releases its slot and is counted as a failure`() {
        val registry = SimpleMeterRegistry()
        val buffer = PaymentBuffer(1, 1, registry, virtualThreadsEnabled = true, maxPending = 1)
        try {
            buffer.submitAsync(Long.MAX_VALUE) { CompletableFuture.failedFuture(IllegalStateException("failed")) }
        } finally {
            buffer.close()
        }
        assertEquals(0.0, registry.get("payment.buffer.pending").gauge().value())
        assertEquals(1.0, registry.get("payment.buffer.tasks").tag("outcome", "failed").counter().count())
    }

    @Test
    fun `virtual payments can all wait concurrently and pending work remains bounded`() {
        val registry = SimpleMeterRegistry()
        val buffer = PaymentBuffer(1, 1, registry, virtualThreadsEnabled = true, maxPending = 64)
        val started = CountDownLatch(64)
        val release = CountDownLatch(1)
        val allVirtual = AtomicBoolean(true)
        try {
            repeat(64) {
                buffer.submit(System.currentTimeMillis() + 10_000) {
                    if (!Thread.currentThread().isVirtual) allVirtual.set(false)
                    started.countDown()
                    release.await(5, TimeUnit.SECONDS)
                }
            }
            assertTrue(started.await(2, TimeUnit.SECONDS))
            assertTrue(allVirtual.get())
            assertEquals(64.0, registry.get("payment.buffer.pending").gauge().value())
            assertThrows(PaymentBufferFull::class.java) { buffer.submit(Long.MAX_VALUE) {} }
        } finally {
            release.countDown()
            buffer.close()
        }
        assertEquals(0.0, registry.get("payment.buffer.pending").gauge().value())
        assertEquals(64.0, registry.get("payment.buffer.tasks").tag("outcome", "completed").counter().count())
        assertThrows(PaymentBufferUnavailable::class.java) { buffer.submit(Long.MAX_VALUE) {} }
    }

    @Test
    fun `a failed virtual payment releases its pending slot`() {
        val registry = SimpleMeterRegistry()
        val buffer = PaymentBuffer(1, 1, registry, virtualThreadsEnabled = true, maxPending = 1)
        try {
            buffer.submit(Long.MAX_VALUE) { error("provider failure") }
        } finally {
            buffer.close()
        }
        assertEquals(0.0, registry.get("payment.buffer.pending").gauge().value())
        assertEquals(1.0, registry.get("payment.buffer.tasks").tag("outcome", "failed").counter().count())
    }
}
