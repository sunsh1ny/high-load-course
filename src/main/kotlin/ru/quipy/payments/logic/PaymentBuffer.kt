package ru.quipy.payments.logic

import io.micrometer.core.instrument.MeterRegistry
import io.micrometer.core.instrument.Gauge
import jakarta.annotation.PreDestroy
import org.slf4j.LoggerFactory
import org.springframework.beans.factory.annotation.Value
import org.springframework.context.annotation.DependsOn
import org.springframework.stereotype.Component
import ru.quipy.common.utils.NamedThreadFactory
import java.util.concurrent.ArrayBlockingQueue
import java.util.concurrent.CompletableFuture
import java.util.concurrent.ExecutorService
import java.util.concurrent.Executors
import java.util.concurrent.RejectedExecutionException
import java.util.concurrent.Semaphore
import java.util.concurrent.Phaser
import java.util.concurrent.ThreadPoolExecutor
import java.util.concurrent.TimeUnit
import java.util.concurrent.TimeoutException
import java.util.concurrent.atomic.AtomicInteger

@Component
@DependsOn("paymentResponseExecutor")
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
    private val pendingSlots = if (virtualThreadsEnabled) Semaphore(maxPending) else null
    private val virtualActive = AtomicInteger()
    private val pendingCompletions = Phaser(1)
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
        submitAsync(deadline, onDiscard) {
            task()
            CompletableFuture.completedFuture(Unit)
        }
    }

    fun submitAsync(deadline: Long, onDiscard: () -> Unit = {}, task: () -> CompletableFuture<Unit>) {
        if (deadline <= System.currentTimeMillis()) throw PaymentDeadlineExceeded()
        if (executor.isShutdown) throw PaymentBufferUnavailable()
        if (pendingSlots != null && !pendingSlots.tryAcquire()) {
            rejected.increment()
            throw PaymentBufferFull()
        }
        pendingCompletions.register()
        try {
            executor.execute {
                if (pendingSlots != null) virtualActive.incrementAndGet()
                val execute = deadline > System.currentTimeMillis()
                val completion = try {
                    if (!execute) {
                        expired.increment()
                        onDiscard()
                        CompletableFuture.completedFuture(Unit)
                    } else {
                        task()
                    }
                } catch (e: Exception) {
                    CompletableFuture.failedFuture(e)
                }
                completion.whenComplete { _, error ->
                    try {
                        if (error != null) {
                            failed.increment()
                            logger.error("Buffered payment failed", error)
                        } else if (execute) {
                            completed.increment()
                        }
                    } finally {
                        if (pendingSlots != null) {
                            virtualActive.decrementAndGet()
                            pendingSlots.release()
                        }
                        pendingCompletions.arriveAndDeregister()
                    }
                }
            }
        } catch (e: RejectedExecutionException) {
            pendingSlots?.release()
            pendingCompletions.arriveAndDeregister()
            if (executor.isShutdown) throw PaymentBufferUnavailable()
            rejected.increment()
            throw PaymentBufferFull()
        }
    }

    @PreDestroy
    fun close() {
        val shutdownDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30)
        executor.shutdown()
        val phase = pendingCompletions.arriveAndDeregister()
        try {
            if (!executor.awaitTermination(30, TimeUnit.SECONDS)) executor.shutdownNow()
            pendingCompletions.awaitAdvanceInterruptibly(
                phase, (shutdownDeadline - System.nanoTime()).coerceAtLeast(0), TimeUnit.NANOSECONDS,
            )
        } catch (e: TimeoutException) {
            executor.shutdownNow()
        } catch (e: InterruptedException) {
            executor.shutdownNow()
            Thread.currentThread().interrupt()
        }
    }
}

class PaymentBufferFull : RuntimeException("Payment buffer is full")
class PaymentBufferUnavailable : RuntimeException("Payment buffer is shutting down")
class PaymentDeadlineExceeded : RuntimeException("Payment deadline has expired")
