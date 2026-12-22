package org.example.streamservice.controller;

import java.util.Map;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;


@RestController
@RequestMapping("api/streams")
public class InstanceController {
    
// Reads the port of the running service instance
         @Value("${server.port}")
    private int port;

     // Reads the application name from application.properties
    @Value("${spring.application.name}")
    private String applicationName;     


     // Identifies which instance processed the request
    @GetMapping("/instance")
    public Map<String, Object> getInstanceInfo() {
          
        return Map.of(
             "service", applicationName,
                "port", port,
                "instanceId", applicationName + ":" + port,
                "status", "up"
        );
    }

}
