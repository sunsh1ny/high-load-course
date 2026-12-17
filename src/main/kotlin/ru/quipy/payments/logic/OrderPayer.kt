package ru.quipy.payments.logic

import org.slf4j.Logger
import org.slf4j.LoggerFactory
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.stereotype.Service
import ru.quipy.core.EventSourcingService
import ru.quipy.payments.api.PaymentAggregate
import java.util.*

@Service
class OrderPayer {

    companion object {
        val logger: Logger = LoggerFactory.getLogger(OrderPayer::class.java)
    }

    @Autowired
    private lateinit var paymentESService: EventSourcingService<UUID, PaymentAggregate, PaymentAggregateState>

    @Autowired
    private lateinit var paymentService: PaymentService

    @Autowired
    private lateinit var paymentBuffer: PaymentBuffer

    @Autowired
    private lateinit var admissionLimiter: PaymentAdmissionLimiter

    fun processPayment(orderId: UUID, amount: Int, paymentId: UUID, deadline: Long): Long {
        val createdAt = System.currentTimeMillis()
        val permit = admissionLimiter.acquire(deadline)
        try {
            paymentBuffer.submitAsync(deadline, onDiscard = permit::close) {
                try {
                    val createdEvent = paymentESService.create {
                        it.create(paymentId, orderId, amount)
                    }
                    logger.trace("Payment ${createdEvent.paymentId} for order $orderId created.")
                    paymentService.submitPaymentRequest(paymentId, amount, createdAt, deadline)
                        .whenComplete { _, _ -> permit.close() }
                } catch (e: Exception) {
                    permit.close()
                    throw e
                }
            }
        } catch (e: Exception) {
            permit.close()
            throw e
        }
        return createdAt
    }
}
