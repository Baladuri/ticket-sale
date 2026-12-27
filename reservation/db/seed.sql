-- Event 1: rows A to J, seats 1 to 10.
INSERT INTO seats (event_id, seat_id)
SELECT 1, chr(ascii('A') + r) || n
FROM generate_series(0, 9) AS r, generate_series(1, 10) AS n
ON CONFLICT DO NOTHING;
