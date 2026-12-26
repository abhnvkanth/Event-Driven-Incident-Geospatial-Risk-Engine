package com.example.incidents;

import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

@RestController
public class IncidentController {
    private final IncidentRepository incidents;
    private final LiveUpdates live;

    public IncidentController(IncidentRepository incidents, LiveUpdates live) {
        this.incidents = incidents;
        this.live = live;
    }

    @PostMapping("/incidents/{id}/resolve")
    public ResponseEntity<String> resolve(@PathVariable("id") Long id) {
        return incidents.findById(id).map(incident -> {
            if ("RESOLVED".equals(incident.getStatus())) {
                return ResponseEntity.ok("already resolved");
            }
            incident.resolve();
            live.send(incidents.save(incident));
            return ResponseEntity.ok("resolved");
        }).orElse(ResponseEntity.notFound().build());
    }
}