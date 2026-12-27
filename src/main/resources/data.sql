CREATE INDEX IF NOT EXISTS idx_event_geo ON event USING gist ((CAST(ST_MakePoint(lon, lat) AS geography)));
CREATE INDEX IF NOT EXISTS idx_event_type_time ON event (type, received_at);
CREATE INDEX IF NOT EXISTS idx_incident_geo ON incident USING gist ((CAST(ST_MakePoint(lon, lat) AS geography)));