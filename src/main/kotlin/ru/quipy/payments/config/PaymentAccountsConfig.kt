package ru.quipy.payments.config

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule
import com.fasterxml.jackson.module.kotlin.registerKotlinModule
import io.micrometer.core.instrument.MeterRegistry
import org.springframework.beans.factory.annotation.Value
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import ru.quipy.core.EventSourcingService
import ru.quipy.payments.api.PaymentAggregate
import ru.quipy.payments.logic.*
import ru.quipy.common.utils.NamedThreadFactory
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.util.*
import java.util.concurrent.ExecutorService
import java.util.concurrent.Executors


@Configuration
class PaymentAccountsConfig {
    companion object {
        private val javaClient = HttpClient.newBuilder().build()
        private val mapper = ObjectMapper().registerKotlinModule().registerModules(JavaTimeModule())
    }

    @Value("\${payment.hostPort}")
    lateinit var paymentProviderHostPort: String

    @Value("\${payment.service-name}")
    lateinit var serviceName: String

    @Value("\${payment.token}")
    lateinit var token: String

    @Value("#{'\${payment.accounts}'.split(',')}")
    lateinit var allowedAccounts: List<String>

    @Bean(destroyMethod = "shutdown")
    fun paymentResponseExecutor(): ExecutorService =
        Executors.newFixedThreadPool(64, NamedThreadFactory("payment-response"))

    @Bean
    fun accountAdapters(
        paymentService: EventSourcingService<UUID, PaymentAggregate, PaymentAggregateState>,
        registry: MeterRegistry,
        paymentResponseExecutor: ExecutorService,
        @Value("\${payment.retry.max-attempts:1}") maxAttempts: Int,
        @Value("\${payment.retry.delay-millis:50}") retryDelayMillis: Long,
        @Value("\${payment.retry.server-timeout-enabled:false}") retryServerTimeout: Boolean,
        @Value("\${payment.provider.window-rate-limiter-enabled:false}") windowRateLimiterEnabled: Boolean,
        @Value("\${payment.http.max-idle-connections:5}") maxIdleConnections: Int,
        @Value("\${payment.http.read-timeout-millis:10000}") readTimeoutMillis: Long,
        @Value("\${payment.http.async-enabled:false}") asyncEnabled: Boolean,
    ): List<PaymentExternalSystemAdapter> {
        val request = HttpRequest.newBuilder()
            .uri(URI("http://${paymentProviderHostPort}/external/accounts?serviceName=$serviceName&token=$token"))
            .GET()
            .build()

        val resp = javaClient.send(request, HttpResponse.BodyHandlers.ofString())

        println("\nPayment accounts list:")
        return mapper.readValue<List<PaymentAccountProperties>>(
            resp.body(),
            mapper.typeFactory.constructCollectionType(List::class.java, PaymentAccountProperties::class.java)
        )
            .filter { it.accountName in allowedAccounts }
            .map { it.copy(enabled = true) }
            .onEach(::println)
            .map {
                if (asyncEnabled) {
                    require(maxAttempts == 1 && !(retryServerTimeout && it.accountName == "acc-7")) {
                        "Async payments require a single provider attempt"
                    }
                    NonBlockingPaymentAdapter(
                        it, paymentService, paymentProviderHostPort, token,
                        paymentResponseExecutor, windowRateLimiterEnabled,
                    )
                } else PaymentExternalSystemAdapterImpl(
                    it,
                    paymentService,
                    paymentProviderHostPort,
                    token,
                    maxAttempts,
                    retryDelayMillis,
                    retryServerTimeout = retryServerTimeout && it.accountName == "acc-7",
                    registry = registry,
                    windowRateLimiterEnabled = windowRateLimiterEnabled,
                    maxIdleConnections = maxIdleConnections,
                    readTimeoutMillis = readTimeoutMillis,
                )
            }
    }
}
