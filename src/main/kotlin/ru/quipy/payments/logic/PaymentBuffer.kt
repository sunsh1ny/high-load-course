package ru.quipy.payments.logic

import io.micrometer.core.instrument.MeterRegistry
import io.micrometer.core.instrument.Gauge
import jakarta.annotation.PreDestroy
import org.slf4j.LoggerFactory
import org.springframework.beans.factory.annotation.Value
import org.springframework.stereotype.Component
import ru.quipy.common.utils.NamedThreadFactory
import java.util.concurrent.ArrayBlockingQueue
import java.util.concurrent.ExecutorService
import java.util.concurrent.Executors
import java.util.concurrent.RejectedExecutionException
import java.util.concurrent.Semaphore
import java.util.concurrent.ThreadPoolExecutor
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger

@Component
class PaymentBuffer(
    @Value("\${payment.buffer.workers:16}") workers: Int,
    @Value("\${payment.buffer.capacity:256}") capacity: Int,
    registry: MeterRegistry,
    @Value("\${payment.buffer.virtual-threads-enabled:false}") virtualThreadsEnabled: Boolean = false,
    @Value("\${payment.buffer.max-pending:60000}") maxPending: Int = 60_000,
) {
    init {
        require(maxPending > 0) { "maxPending must be positive" }
    }

    private val logger = LoggerFactory.getLogger(javaClass)
    private val platformExecutor = if (virtualThreadsEnabled) null else ThreadPoolExecutor(
        workers, workers, 0L, TimeUnit.MILLISECONDS,
        ArrayBlockingQueue(capacity), NamedThreadFactory("payment-submission-executor"),
        ThreadPoolExecutor.AbortPolicy(),
    )
    // Keep an explicit bound even though the virtual-thread executor has no task queue.
    // Provider concurrency remains limited separately by PaymentAccountCallLimiter.
    private val pendingSlots = if (virtualThreadsEnabled) Semaphore(maxPending) else null
    private val virtualActive = AtomicInteger()
    private val executor: ExecutorService = platformExecutor ?: Executors.newThreadPerTaskExecutor(
        Thread.ofVirtual().name("payment-", 0).factory(),
    )
    private val rejected = registry.counter("payment.buffer.rejected", "reason", "full")
    private val expired = registry.counter("payment.buffer.tasks", "outcome", "expired")
    private val failed = registry.counter("payment.buffer.tasks", "outcome", "failed")
    private val completed = registry.counter("payment.buffer.tasks", "outcome", "completed")

    init {
        Gauge.builder("payment.buffer.queued", executor) {
            platformExecutor?.queue?.size?.toDouble() ?: 0.0
        }.register(registry)
        Gauge.builder("payment.buffer.active", executor) {
            platformExecutor?.activeCount?.toDouble() ?: virtualActive.get().toDouble()
        }.register(registry)
        Gauge.builder("payment.buffer.pending", executor) {
            pendingSlots?.let { maxPending - it.availablePermits() }?.toDouble()
                ?: (platformExecutor!!.queue.size + platformExecutor.activeCount).toDouble()
        }.register(registry)
        val bufferCapacity = if (virtualThreadsEnabled) maxPending else capacity
        Gauge.builder("payment.buffer.capacity", bufferCapacity) { it.toDouble() }.strongReference(true).register(registry)
    }

    fun submit(deadline: Long, onDiscard: () -> Unit = {}, task: () -> Unit) {
        if (deadline <= System.currentTimeMillis()) throw PaymentDeadlineExceeded()
        if (executor.isShutdown) throw PaymentBufferUnavailable()
        if (pendingSlots != null && !pendingSlots.tryAcquire()) {
            rejected.increment()
            throw PaymentBufferFull()
        }
        try {
            executor.execute {
                if (pendingSlots != null) virtualActive.incrementAndGet()
                try {
                    if (deadline <= System.currentTimeMillis()) {
                        expired.increment()
                        onDiscard()
                    } else {
                        try {
                            task()
                            completed.increment()
                        } catch (e: Exception) {
                            failed.increment()
                            logger.error("Buffered payment failed", e)
                        }
                    }
                } finally {
                    if (pendingSlots != null) {
                        virtualActive.decrementAndGet()
                        pendingSlots.release()
                    }
                }
            }
        } catch (e: RejectedExecutionException) {
            pendingSlots?.release()
            if (executor.isShutdown) throw PaymentBufferUnavailable()
            rejected.increment()
            throw PaymentBufferFull()
        }
    }

    @PreDestroy
    fun close() {
        executor.shutdown()
        try {
            if (!executor.awaitTermination(30, TimeUnit.SECONDS)) executor.shutdownNow()
        } catch (e: InterruptedException) {
            executor.shutdownNow()
            Thread.currentThread().interrupt()
        }
    }
}

class PaymentBufferFull : RuntimeException("Payment buffer is full")
class PaymentBufferUnavailable : RuntimeException("Payment buffer is shutting down")
class PaymentDeadlineExceeded : RuntimeException("Payment deadline has expired")
