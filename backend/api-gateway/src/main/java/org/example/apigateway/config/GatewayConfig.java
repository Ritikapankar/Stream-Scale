package org.example.apigateway.config;

import org.springframework.cloud.gateway.route.RouteLocator;
import org.springframework.cloud.gateway.route.builder.RouteLocatorBuilder;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class GatewayConfig {

    @Bean
    public RouteLocator gatewayRoutes(
            RouteLocatorBuilder builder
    ) {

        return builder.routes()

                // Route viewer event requests to Stream Service
                .route("stream-service", route -> route

                        .path("/api/streams/**")

                        .uri("lb://stream-service")
                )

                // Route analytics requests to Analytics Service
                .route("analytics-service", route -> route

                        .path("/api/analytics/**")

                        .uri("lb://analytics-service")
                )

                // Route Kafka monitoring requests
                .route("kafka-monitoring", route -> route

                        .path("/api/kafka/**")

                        .uri("lb://analytics-service")
                )

                // Route existing static frontend pages
                .route("frontend", route -> route

                        .path(
                                "/",
                                "/index.html",
                                "/monitor.html"
                        )

                        .uri("lb://stream-service")
                )

                .build();
    }
}


//lb:// Spring Cloud LoadBalancer ko instruct karta hai ki registered service instances mein se ek suitable instance select kare