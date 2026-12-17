package ru.quipy.payments.logic

import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit

class WindowPaymentAccountRateLimiterTest {
    @Test
    fun `a full window waits for expiry and a short deadline does not consume a slot`() {
        val period = TimeUnit.MILLISECONDS.toNanos(200)
        val limiter = WindowPaymentAccountRateLimiter(3, period)
        assertFalse(limiter.awaitPermit(System.currentTimeMillis() - 1))
        val started = System.nanoTime()
        repeat(3) { assertTrue(limiter.awaitPermit(System.currentTimeMillis() + 1_000)) }
        assertFalse(limiter.awaitPermit(System.currentTimeMillis() + 25))
        assertTrue(limiter.awaitPermit(System.currentTimeMillis() + 1_000))
        assertTrue(System.nanoTime() - started >= period)
    }

    @Test
    fun `concurrent callers cannot all bypass the window limit`() {
        val period = TimeUnit.MILLISECONDS.toNanos(100)
        val limiter = WindowPaymentAccountRateLimiter(8, period)
        val ready = CountDownLatch(32)
        val start = CountDownLatch(1)
        Executors.newVirtualThreadPerTaskExecutor().use { executor ->
            val calls = (1..32).map {
                executor.submit<Long> {
                    ready.countDown()
                    start.await()
                    check(limiter.awaitPermit(System.currentTimeMillis() + 5_000))
                    System.nanoTime()
                }
            }
            try {
                assertTrue(ready.await(2, TimeUnit.SECONDS))
            } finally {
                start.countDown()
            }
            val granted = calls.map { it.get(6, TimeUnit.SECONDS) }.sorted()
            // 32 grants need four windows; allow a little scheduling delay in observation.
            assertTrue(granted.last() - granted.first() >= 3 * period - TimeUnit.MILLISECONDS.toNanos(20))
        }
    }

    @Test
    fun `rejects invalid window settings`() {
        assertThrows(IllegalArgumentException::class.java) { WindowPaymentAccountRateLimiter(0) }
        assertThrows(IllegalArgumentException::class.java) { WindowPaymentAccountRateLimiter(1, 0) }
    }
}
