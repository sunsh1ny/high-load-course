package ru.quipy.config

import com.zaxxer.hikari.HikariDataSource
import io.micrometer.core.instrument.Gauge
import io.micrometer.core.instrument.MeterRegistry
import org.slf4j.LoggerFactory
import org.springframework.context.annotation.Profile
import org.springframework.stereotype.Component
import ru.quipy.core.EventSourcingProperties

/** Expose the settings actually bound by Tiny ES, rather than only the profile text. */
@Component
@Profile("case9")
class Case9PersistenceDiagnostics(
    properties: EventSourcingProperties,
    dataSource: HikariDataSource,
    registry: MeterRegistry,
) {
    init {
        Gauge.builder("payment.persistence.batch.enabled", properties) {
            if (it.batchEnabled) 1.0 else 0.0
        }.register(registry)
        Gauge.builder("payment.persistence.batch.size", properties) { it.batchSize.toDouble() }.register(registry)
        Gauge.builder("payment.persistence.batch.period.millis", properties) { it.batchPeriodMillis.toDouble() }
            .register(registry)
        LoggerFactory.getLogger(javaClass).info(
            "Case9 persistence: batchEnabled={}, batchMode={}, batchSize={}, batchPeriodMillis={}, maximumPoolSize={}",
            properties.batchEnabled, properties.batchMode, properties.batchSize,
            properties.batchPeriodMillis, dataSource.maximumPoolSize,
        )
    }
}
