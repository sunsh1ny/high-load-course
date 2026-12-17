package ru.quipy.payments.logic

import com.sun.net.httpserver.HttpServer
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import org.mockito.Mockito.*
import ru.quipy.core.EventSourcingService
import ru.quipy.payments.api.PaymentAggregate
import ru.quipy.payments.api.PaymentProcessedEvent
import ru.quipy.payments.api.PaymentSubmittedEvent
import java.net.InetSocketAddress
import java.net.URLDecoder
import java.time.Duration
import java.util.UUID
import java.util.concurrent.CompletableFuture
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.CountDownLatch
import java.util.concurrent.ExecutionException
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger

class NonBlockingPaymentAdapterTest {
    @Test
    fun `returns before the response and keeps concurrency permits until completion`() {
        Provider(expectedRequests = 2).use { provider ->
            val es = eventStore()
            val adapter = adapter(provider, es, parallelRequests = 2)
            val firstId = UUID.randomUUID()
            val first = assertTimeoutPreemptively<CompletableFuture<Unit>>(Duration.ofSeconds(2)) {
                adapter.performPaymentAsync(firstId, 100, now(), now() + 5_000)
            }
            val second = adapter.performPaymentAsync(UUID.randomUUID(), 100, now(), now() + 5_000)
            assertTrue(provider.started.await(2, TimeUnit.SECONDS))
            assertFalse(first.isDone)
            assertFalse(second.isDone)
            assertTrue(events(es, firstId).none { it is PaymentProcessedEvent })

            adapter.performPaymentAsync(UUID.randomUUID(), 100, now(), now() + 50).get(1, TimeUnit.SECONDS)
            assertEquals(2, provider.requests.size)
            provider.release.countDown()
            CompletableFuture.allOf(first, second).get(3, TimeUnit.SECONDS)
            assertTrue(events(es, firstId).filterIsInstance<PaymentProcessedEvent>().single().success)

            adapter.performPaymentAsync(UUID.randomUUID(), 100, now(), now() + 2_000).get(3, TimeUnit.SECONDS)
            assertEquals(3, provider.requests.size)
        }
    }

    @Test
    fun `the deadline also bounds waiting for the response body and does not retry`() {
        Provider(headersBeforeRelease = true).use { provider ->
            val es = eventStore()
            val adapter = adapter(provider, es, parallelRequests = 1)
            val id = UUID.randomUUID()
            val completion = adapter.performPaymentAsync(id, 100, now(), now() + 400)
            assertTrue(provider.started.await(2, TimeUnit.SECONDS))
            completion.get(2, TimeUnit.SECONDS)
            val result = events(es, id).filterIsInstance<PaymentProcessedEvent>().single()
            assertFalse(result.success)
            assertEquals("Request timeout", result.reason)
            assertEquals(1, provider.requests.size)

            provider.release.countDown()
            adapter.performPaymentAsync(UUID.randomUUID(), 100, now(), now() + 2_000).get(3, TimeUnit.SECONDS)
            assertEquals(2, provider.requests.size)
        }
    }

    @Test
    fun `a non-success HTTP status cannot be recorded as a successful payment`() {
        Provider(status = 502).use { provider ->
            provider.release.countDown()
            val es = eventStore()
            val id = UUID.randomUUID()
            adapter(provider, es).performPaymentAsync(id, 100, now(), now() + 2_000).get(3, TimeUnit.SECONDS)
            assertFalse(events(es, id).filterIsInstance<PaymentProcessedEvent>().single().success)
            assertEquals(1, provider.requests.size)
        }
    }

    @Test
    fun `a persistence failure completes exceptionally and releases the concurrency permit`() {
        Provider().use { provider ->
            provider.release.countDown()
            val updates = AtomicInteger()
            val es = mock(EventSourcingService::class.java) { invocation ->
                if (invocation.method.name == "update" && updates.incrementAndGet() == 2) {
                    throw IllegalStateException("persistence failure")
                }
                null
            } as EventSourcingService<UUID, PaymentAggregate, PaymentAggregateState>
            val adapter = adapter(provider, es, parallelRequests = 1)
            val first = adapter.performPaymentAsync(UUID.randomUUID(), 100, now(), now() + 2_000)
            assertThrows(ExecutionException::class.java) { first.get(3, TimeUnit.SECONDS) }
            adapter.performPaymentAsync(UUID.randomUUID(), 100, now(), now() + 2_000).get(3, TimeUnit.SECONDS)
            assertEquals(2, provider.requests.size)
        }
    }

    private fun eventStore(): EventSourcingService<UUID, PaymentAggregate, PaymentAggregateState> =
        mock(EventSourcingService::class.java) { null } as EventSourcingService<UUID, PaymentAggregate, PaymentAggregateState>

    private fun adapter(
        provider: Provider,
        es: EventSourcingService<UUID, PaymentAggregate, PaymentAggregateState>,
        parallelRequests: Int = 2,
    ) = NonBlockingPaymentAdapter(
        PaymentAccountProperties("test", "acc-12", parallelRequests, 10_000, 30, Duration.ofMillis(10), true),
        es, "127.0.0.1:${provider.server.address.port}", "test-token", provider.callbacks,
    )

    private fun events(es: EventSourcingService<UUID, PaymentAggregate, PaymentAggregateState>, id: UUID): List<Any> {
        val state = PaymentAggregateState()
        state.paymentCreatedApply(state.create(id, UUID.randomUUID(), 100))
        return mockingDetails(es).invocations
            .filter { it.method.name == "update" && it.arguments[0] == id }
            .map { invocation ->
                val command = invocation.arguments.filterIsInstance<Function1<*, *>>().single() as (PaymentAggregateState) -> Any
                val event = command(state)
                when (event) {
                    is PaymentSubmittedEvent -> state.paymentSubmittedApply(event)
                    is PaymentProcessedEvent -> state.paymentSubmittedApply(event)
                }
                event
            }
    }

    private class Provider(
        expectedRequests: Int = 1,
        private val headersBeforeRelease: Boolean = false,
        private val status: Int = 200,
    ) : AutoCloseable {
        val callbacks = Executors.newFixedThreadPool(2)
        val server: HttpServer = HttpServer.create(InetSocketAddress("127.0.0.1", 0), 0)
        val started = CountDownLatch(expectedRequests)
        val release = CountDownLatch(1)
        val requests = CopyOnWriteArrayList<Map<String, String>>()
        private val handlers = Executors.newCachedThreadPool()

        init {
            server.executor = handlers
            server.createContext("/external/process") { exchange ->
                try {
                    val params = exchange.requestURI.rawQuery.split('&').associate {
                        val pair = it.split('=', limit = 2)
                        pair[0] to URLDecoder.decode(pair[1], Charsets.UTF_8)
                    }
                    requests.add(params)
                    val body = """{"transactionId":"${params["transactionId"]}","paymentId":"${params["paymentId"]}","result":true,"message":"test"}""".toByteArray()
                    exchange.responseHeaders.add("Content-Type", "application/json")
                    if (headersBeforeRelease) exchange.sendResponseHeaders(status, body.size.toLong())
                    started.countDown()
                    release.await(5, TimeUnit.SECONDS)
                    if (!headersBeforeRelease) exchange.sendResponseHeaders(status, body.size.toLong())
                    exchange.responseBody.use { it.write(body) }
                } catch (_: Exception) {
                } finally {
                    exchange.close()
                }
            }
            server.start()
        }

        override fun close() {
            release.countDown()
            server.stop(0)
            handlers.shutdownNow()
            callbacks.shutdownNow()
        }
    }
}
