package com.flashsale.chaos;

import com.flashsale.api.TicketApiApplication;
import com.flashsale.worker.SaleWorkerApplication;
import org.springframework.boot.SpringBootConfiguration;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.context.annotation.ComponentScan;
import org.springframework.context.annotation.FilterType;

/**
 * Combined Spring Boot configuration for integration & chaos tests.
 * Excludes the two standalone @SpringBootApplication entrypoints (and their @EnableScheduling)
 * so tests can drive scheduled jobs deterministically without background interference.
 */
@SpringBootConfiguration
@EnableAutoConfiguration
@ComponentScan(
        basePackages = "com.flashsale",
        excludeFilters = {
                @ComponentScan.Filter(type = FilterType.ASSIGNABLE_TYPE, classes = {
                        TicketApiApplication.class,
                        SaleWorkerApplication.class
                })
        }
)
public class ChaosTestApplication {
}
