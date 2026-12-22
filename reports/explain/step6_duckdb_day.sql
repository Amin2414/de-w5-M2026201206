SELECT z.district,
               COUNT(*) AS trips,
               ROUND(SUM(t.fare), 2) AS revenue,
               ROUND(AVG(t.distance_km), 3) AS avg_distance_km
        FROM read_parquet('C:/Users/Amin/Desktop/hefte5/de-w5-M2026201206/data/trips_2026201206/*.parquet') t
        JOIN read_csv_auto('C:/Users/Amin/Desktop/hefte5/de-w5-M2026201206/data/zones_2026201206.csv') z ON t.pickup_zone = z.zone_id
        WHERE t.fare > 0 AND t.distance_km > 0
          AND CAST(t.pickup_ts AS DATE) = DATE '2026-02-14'
        GROUP BY 1
        ORDER BY 1
