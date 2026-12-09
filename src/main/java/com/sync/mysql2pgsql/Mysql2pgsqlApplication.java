package com.sync.mysql2pgsql;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;

@SpringBootApplication
@ConfigurationPropertiesScan
public class Mysql2pgsqlApplication {

    public static void main(String[] args) {
        SpringApplication.run(Mysql2pgsqlApplication.class, args);
    }
}
