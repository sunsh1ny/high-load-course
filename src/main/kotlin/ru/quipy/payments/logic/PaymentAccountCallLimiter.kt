package ru.quipy.payments.logic

import java.util.concurrent.Semaphore
import java.util.concurrent.TimeUnit

internal class PaymentAccountCallLimiter(
    ratePerSecond: Int,
    parallelRequests: Int,
    ratePeriodNanos: Long = PAYMENT_RATE_PERIOD_NANOS,
    windowRateLimiterEnabled: Boolean = false,
) {
    private val rateLimiter = PaymentAccountRateLimiter(ratePerSecond, ratePeriodNanos)
    private val windowRateLimiter = if (windowRateLimiterEnabled) {
        WindowPaymentAccountRateLimiter(ratePerSecond, ratePeriodNanos)
    } else null

    init {
        require(parallelRequests > 0) { "parallelRequests must be positive" }
    }

    private val inFlight = Semaphore(parallelRequests, true)

    fun <T : Any> executeBefore(deadlineMillis: Long, call: () -> T): T? {
        val remainingMillis = deadlineMillis - System.currentTimeMillis()
        if (remainingMillis <= 0 || !inFlight.tryAcquire(remainingMillis, TimeUnit.MILLISECONDS)) {
            return null
        }

        try {
            val permitted = windowRateLimiter?.awaitPermit(deadlineMillis) ?: rateLimiter.awaitPermit(deadlineMillis)
            if (!permitted) return null
            return call()
        } finally {
            inFlight.release()
        }
    }
}
