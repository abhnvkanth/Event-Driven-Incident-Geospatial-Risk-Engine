package com.example.incidents;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
public class IncidentResolver {
    private static final Logger log = LoggerFactory.getLogger(IncidentResolver.class);
    private final IncidentRepository incidents;
    private final LiveUpdates live;
    private final long quietMinutes;

    public IncidentResolver(IncidentRepository incidents, LiveUpdates live,
                            @Value("${incidents.quiet-minutes:10}") long quietMinutes) {
        this.incidents = incidents;
        this.live = live;
        this.quietMinutes = quietMinutes;
    }

    @Scheduled(fixedDelay = 30000)
    public void resolveQuiet() {
        Instant since = Instant.now().minus(Duration.ofMinutes(quietMinutes));
        List<Incident> quiet = incidents.findQuiet(since);
        for (Incident incident : quiet) {
            incident.resolve();
            live.send(incidents.save(incident));
            log.info("Incident {} auto-resolved after {} quiet minutes",
                    incident.getId(), quietMinutes);
        }
    }
}