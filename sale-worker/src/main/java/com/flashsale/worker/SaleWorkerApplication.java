package com.flashsale.worker;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

@SpringBootApplication(scanBasePackages = {
        "com.flashsale.common",
        "com.flashsale.worker"
})
@EnableScheduling
public class SaleWorkerApplication {

    public static void main(String[] args) {
        SpringApplication.run(SaleWorkerApplication.class, args);
    }
}
