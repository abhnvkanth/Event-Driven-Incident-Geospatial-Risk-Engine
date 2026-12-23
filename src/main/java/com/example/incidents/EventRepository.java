package com.example.incidents;

import java.time.Instant;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;

public interface EventRepository extends JpaRepository<Event, Long> {

    boolean existsByEventId(String eventId);

    @Query(value = """
        SELECT count(*) FROM event
        WHERE type = :type AND received_at >= :since
        AND ST_DWithin(
            CAST(ST_MakePoint(lon, lat) AS geography),
            CAST(ST_MakePoint(:lon, :lat) AS geography),
            10000)
        """, nativeQuery = true)
    long countNearby(String type, double lat, double lon, Instant since);
}