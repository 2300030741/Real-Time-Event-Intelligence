-- Run one statement at a time in the dashboard SQL explorer.
SELECT event_type, COUNT(*) AS events, COUNT(DISTINCT user_id) AS exact_users,
       SUM(value) AS total_value
FROM silver GROUP BY event_type ORDER BY events DESC;

SELECT reason, COUNT(*) AS events
FROM quarantine GROUP BY reason ORDER BY events DESC;

SELECT window_start, window_end, event_type, events, users, total_value
FROM gold ORDER BY window_end DESC LIMIT 100;

SELECT MAX(kafka_ts) AS newest_clean_ingestion, MAX(event_ts) AS newest_event
FROM silver;
