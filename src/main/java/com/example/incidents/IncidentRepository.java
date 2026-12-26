package com.example.incidents;

import java.time.Instant;
import java.util.List;
import org.springframework.data.jpa.repository.*;

public interface IncidentRepository extends JpaRepository<Incident, Long> {

    @Query(value = """
        SELECT EXISTS (SELECT 1 FROM incident
        WHERE type = :type AND status = 'OPEN'
        AND ST_DWithin(
            CAST(ST_MakePoint(lon, lat) AS geography),
            CAST(ST_MakePoint(:lon, :lat) AS geography),
            10000))
        """, nativeQuery = true)
    boolean openNearby(String type, double lat, double lon);

    @Query(value = """
        SELECT i.* FROM incident i
        WHERE i.status = 'OPEN'
        AND NOT EXISTS (
            SELECT 1 FROM event e
            WHERE e.type = i.type AND e.received_at >= :since
            AND ST_DWithin(
                CAST(ST_MakePoint(e.lon, e.lat) AS geography),
                CAST(ST_MakePoint(i.lon, i.lat) AS geography),
                10000))
        """, nativeQuery = true)
    List<Incident> findQuiet(Instant since);
}