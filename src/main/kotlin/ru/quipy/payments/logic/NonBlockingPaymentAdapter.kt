package ru.quipy.payments.logic

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.kotlin.registerKotlinModule
import okhttp3.HttpUrl.Companion.toHttpUrl
import ru.quipy.core.EventSourcingService
import ru.quipy.payments.api.PaymentAggregate
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.net.http.HttpTimeoutException
import java.time.Duration
import java.util.UUID
import java.util.concurrent.CancellationException
import java.util.concurrent.CompletableFuture
import java.util.concurrent.CompletionException
import java.util.concurrent.Executor
import java.util.concurrent.TimeUnit
import java.util.concurrent.TimeoutException

class NonBlockingPaymentAdapter(
    private val properties: PaymentAccountProperties,
    private val paymentESService: EventSourcingService<UUID, PaymentAggregate, PaymentAggregateState>,
    private val paymentProviderHostPort: String,
    private val token: String,
    private val responseExecutor: Executor,
    windowRateLimiterEnabled: Boolean = false,
) : PaymentExternalSystemAdapter {
    companion object {
        private val mapper = ObjectMapper().registerKotlinModule()
        private val client = HttpClient.newBuilder()
            .version(HttpClient.Version.HTTP_1_1)
            .connectTimeout(Duration.ofSeconds(10))
            .build()
    }

    private val limiter = PaymentAccountCallLimiter(
        properties.rateLimitPerSec, properties.parallelRequests,
        windowRateLimiterEnabled = windowRateLimiterEnabled,
    )

    override fun performPaymentAsync(
        paymentId: UUID, amount: Int, paymentStartedAt: Long, deadline: Long,
    ): CompletableFuture<Unit> {
        val transactionId = UUID.randomUUID()
        val submittedAt = now()
        paymentESService.update(paymentId) {
            it.logSubmission(true, transactionId, submittedAt, Duration.ofMillis(submittedAt - paymentStartedAt))
        }
        val permit = try {
            limiter.acquireBefore(deadline)
        } catch (e: InterruptedException) {
            try {
                return recordResult(paymentId, transactionId, false, "Payment interrupted")
            } finally {
                Thread.currentThread().interrupt()
            }
        }
        if (permit == null) {
            return recordResult(paymentId, transactionId, false, "Payment deadline expired before provider call")
        }
        try {
            val remainingMillis = deadline - now()
            if (remainingMillis <= 0) {
                permit.close()
                return recordResult(paymentId, transactionId, false, "Payment deadline expired before provider call")
            }
            val url = "http://$paymentProviderHostPort/external/process".toHttpUrl().newBuilder()
                .addQueryParameter("serviceName", properties.serviceName)
                .addQueryParameter("token", token)
                .addQueryParameter("accountName", properties.accountName)
                .addQueryParameter("transactionId", transactionId.toString())
                .addQueryParameter("paymentId", paymentId.toString())
                .addQueryParameter("amount", amount.toString())
                .build()
            val request = HttpRequest.newBuilder(url.toUri())
                .timeout(Duration.ofMillis(remainingMillis))
                .POST(HttpRequest.BodyPublishers.noBody())
                .build()
            val network = client.sendAsync(request, HttpResponse.BodyHandlers.ofString())
            val timed = network.copy().orTimeout(remainingMillis, TimeUnit.MILLISECONDS)
            timed.whenComplete { _, error ->
                if (unwrap(error) is TimeoutException) network.cancel(true)
            }
            return timed.handleAsync({ response, error ->
                val cause = unwrap(error)
                val result = if (cause != null) {
                    ExternalSysResponse(transactionId.toString(), paymentId.toString(), false, when (cause) {
                        is TimeoutException, is HttpTimeoutException -> "Request timeout"
                        is CancellationException -> "Request cancelled"
                        else -> "Provider request failed (${cause.javaClass.simpleName})"
                    })
                } else {
                    parseResponse(response, paymentId, transactionId)
                }
                paymentESService.update(paymentId) {
                    it.logProcessing(result.result, now(), transactionId, reason = result.message)
                }
                Unit
            }, responseExecutor).whenComplete { _, _ -> permit.close() }
        } catch (e: Exception) {
            permit.close()
            return recordResult(paymentId, transactionId, false, "Provider request failed (${e.javaClass.simpleName})")
        }
    }

    private fun recordResult(paymentId: UUID, transactionId: UUID, success: Boolean, reason: String): CompletableFuture<Unit> {
        paymentESService.update(paymentId) { it.logProcessing(success, now(), transactionId, reason = reason) }
        return CompletableFuture.completedFuture(Unit)
    }

    private fun parseResponse(response: HttpResponse<String>, paymentId: UUID, transactionId: UUID): ExternalSysResponse = try {
        val parsed = mapper.readValue(response.body(), ExternalSysResponse::class.java)
        if (response.statusCode() in 200..299) parsed else ExternalSysResponse(
            transactionId.toString(), paymentId.toString(), false,
            parsed.message ?: "Provider returned HTTP ${response.statusCode()}",
        )
    } catch (e: Exception) {
        ExternalSysResponse(transactionId.toString(), paymentId.toString(), false, "Invalid provider response")
    }

    private fun unwrap(error: Throwable?): Throwable? =
        if (error is CompletionException) error.cause ?: error else error

    override fun price() = properties.price
    override fun isEnabled() = properties.enabled
    override fun name() = properties.accountName
}
