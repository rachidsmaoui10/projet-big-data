-- Donnees synthetiques reservees a la base ephemere de test.
BEGIN;
INSERT INTO dw.dim_borough(borough_name) VALUES ('Test borough');
INSERT INTO dw.dim_service_zone(service_zone_name) VALUES ('Test service');
INSERT INTO dw.dim_zone(location_id, zone_name, borough_id, service_zone_id)
SELECT z, CASE WHEN z = 2 THEN 'Test Airport' ELSE 'Test zone ' || z END,
       b.borough_id, s.service_zone_id
FROM (VALUES (1), (2)) AS zones(z)
CROSS JOIN dw.dim_borough b CROSS JOIN dw.dim_service_zone s;

INSERT INTO dw.dim_month VALUES
    ('2025-01-01', 2025, 1, 1),
    ('2025-02-01', 2025, 1, 2),
    ('2025-03-01', 2025, 1, 3);
INSERT INTO dw.dim_date VALUES
    ('2025-01-15', '2025-01-01', 15, 3, FALSE),
    ('2025-02-15', '2025-02-01', 15, 6, TRUE),
    ('2025-03-15', '2025-03-01', 15, 6, TRUE),
    ('2025-03-09', '2025-03-01', 9, 7, TRUE);
INSERT INTO dw.dim_hour VALUES (12), (2), (3);
INSERT INTO dw.dim_vendor VALUES (1, 'Test vendor');
INSERT INTO dw.dim_rate_code VALUES (1, 'Standard');
INSERT INTO dw.dim_payment_type VALUES (1, 'Card');
COMMIT;
