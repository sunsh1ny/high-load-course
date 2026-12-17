package ru.quipy.payments.logic

import java.util.concurrent.TimeUnit
import java.util.concurrent.locks.ReentrantLock

/** Limit starts in a rolling window without serializing them through a sleep per request. */
internal class WindowPaymentAccountRateLimiter(
    ratePerSecond: Int,
    private val periodNanos: Long = PAYMENT_RATE_PERIOD_NANOS,
) {
    init {
        require(ratePerSecond > 0) { "ratePerSecond must be positive" }
        require(periodNanos > 0) { "periodNanos must be positive" }
    }

    private val lock = ReentrantLock(true)
    private val windowChanged = lock.newCondition()
    private val starts = LongArray(ratePerSecond)
    private var head = 0
    private var size = 0

    fun awaitPermit(deadlineMillis: Long): Boolean {
        val remainingMillis = deadlineMillis - System.currentTimeMillis()
        if (remainingMillis <= 0 || !lock.tryLock(remainingMillis, TimeUnit.MILLISECONDS)) return false
        try {
            while (true) {
                val remaining = deadlineMillis - System.currentTimeMillis()
                if (remaining <= 0) return false
                val now = System.nanoTime()
                while (size > 0 && now - starts[head] >= periodNanos) {
                    head = (head + 1) % starts.size
                    size--
                }
                if (size < starts.size) {
                    starts[(head + size) % starts.size] = now
                    size++
                    return true
                }
                val wait = periodNanos - (now - starts[head])
                if (wait >= TimeUnit.MILLISECONDS.toNanos(remaining)) return false
                // await releases the lock, so other callers can use available slots immediately.
                windowChanged.awaitNanos(wait)
            }
        } finally {
            lock.unlock()
        }
    }
}
