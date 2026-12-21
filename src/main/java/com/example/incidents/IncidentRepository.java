package com.example.incidents;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;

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
}