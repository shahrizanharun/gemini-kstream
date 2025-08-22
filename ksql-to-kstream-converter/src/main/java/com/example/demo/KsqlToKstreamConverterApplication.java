package com.example.demo;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;
import org.springframework.kafka.annotation.EnableKafkaStreams;
import org.springframework.kafka.config.TopicBuilder;

@SpringBootApplication
@EnableKafkaStreams
public class KsqlToKstreamConverterApplication {

    public static void main(String[] args) {
        SpringApplication.run(KsqlToKstreamConverterApplication.class, args);
    }

    @Bean
    public NewTopic topic1() {
        return TopicBuilder.name("MCIPD-RAPTOR_SYSLOG").partitions(1).replicas(1).build();
    }

    @Bean
    public NewTopic topic2() {
        return TopicBuilder.name("MCIPD_EVENT_ANALYSIS").partitions(1).replicas(1).build();
    }

    @Bean
    public NewTopic topic3() {
        return TopicBuilder.name("MCIPD_EVENT_ANALYSIS_FINAL").partitions(1).replicas(1).build();
    }
}
