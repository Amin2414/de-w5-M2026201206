SELECT /*+ BROADCAST(z) */
       z.district            AS district,
       t.trip_day            AS trip_day,
       COUNT(*)              AS trips,
       ROUND(SUM(t.fare), 2) AS revenue,
       ROUND(AVG(t.distance_km), 3) AS avg_distance_km
FROM trips_clean t
JOIN zones_v z ON t.pickup_zone = z.zone_id
GROUP BY z.district, t.trip_day
