package com.adledger;

import org.mybatis.spring.annotation.MapperScan;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

@SpringBootApplication
@MapperScan("com.adledger.infrastructure.mapper")
@EnableScheduling
public class AdLedgerApplication {

    public static void main(String[] args) {
        SpringApplication.run(AdLedgerApplication.class, args);
    }
}
