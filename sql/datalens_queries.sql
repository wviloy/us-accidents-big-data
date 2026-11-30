-- KPI cards
SELECT accident_count, round(avg_duration_min::numeric, 2) AS avg_duration_min,
       state_count, min_date, max_date FROM mart_accidents_overview;

-- Severity distribution by weather (stacked bars; filters: weather, severity)
SELECT event_month, state, weather_condition, severity, accident_count FROM mart_weather_severity_slice;

-- Visibility and duration (bar chart; sort by visibility band)
SELECT event_month, state, severity, visibility_band, accident_count, mean_duration_min, median_duration_min
FROM mart_visibility_duration_slice;

-- Weekday x hour heatmap
SELECT event_month, state, severity, weekday_num, weekday, event_hour, is_weekend, accident_count
FROM mart_accidents_time_slice;

-- Daily events, suitable for comparing weekday/weekend distributions
SELECT event_date, is_weekend, accident_count FROM mart_accidents_daily_counts;

-- US state map (DataLens Geo chart: state location or centroid)
SELECT event_month, state, severity, accident_count, mean_lat, mean_lng FROM mart_accidents_geo_slice;

-- KPI selectors can filter event month, state and severity
SELECT event_month, state, severity, accident_count, avg_duration_min FROM mart_accidents_kpi_slice;
