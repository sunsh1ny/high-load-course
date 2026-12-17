package ru.quipy.payments.logic

import io.micrometer.core.instrument.simple.SimpleMeterRegistry
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean

class Case9PaymentBufferTest {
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
            // A pool with one ordinary worker would leave 63 payments waiting in its queue.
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
