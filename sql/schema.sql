CREATE TABLE IF NOT EXISTS mart_accidents_overview (
  singleton_key SMALLINT NOT NULL DEFAULT 1 PRIMARY KEY CHECK (singleton_key = 1),
  accident_count BIGINT NOT NULL,
  duration_count BIGINT NOT NULL,
  avg_duration_min DOUBLE PRECISION,
  state_count INTEGER NOT NULL,
  min_date DATE,
  max_date DATE,
  avg_severity DOUBLE PRECISION
);
CREATE TABLE IF NOT EXISTS mart_weather_severity (
  weather_condition TEXT NOT NULL,
  severity SMALLINT NOT NULL,
  accident_count BIGINT NOT NULL,
  PRIMARY KEY (weather_condition,severity)
);
CREATE TABLE IF NOT EXISTS mart_visibility_duration (
  visibility_band TEXT NOT NULL,
  accident_count BIGINT NOT NULL,
  mean_duration_min DOUBLE PRECISION,
  median_duration_min DOUBLE PRECISION,
  PRIMARY KEY (visibility_band)
);
CREATE TABLE IF NOT EXISTS mart_accidents_time (
  weekday_num SMALLINT NOT NULL,
  weekday TEXT NOT NULL,
  event_hour SMALLINT NOT NULL,
  is_weekend BOOLEAN NOT NULL,
  accident_count BIGINT NOT NULL,
  PRIMARY KEY (weekday_num,event_hour)
);
CREATE TABLE IF NOT EXISTS mart_accidents_geo (
  state CHAR(2) NOT NULL,
  accident_count BIGINT NOT NULL,
  mean_severity DOUBLE PRECISION,
  mean_lat DOUBLE PRECISION,
  mean_lng DOUBLE PRECISION,
  PRIMARY KEY (state)
);
CREATE TABLE IF NOT EXISTS mart_infrastructure_severity (
  feature TEXT NOT NULL,
  present BOOLEAN,
  severity SMALLINT NOT NULL,
  accident_count BIGINT NOT NULL,
  PRIMARY KEY (feature,present,severity)
);
CREATE TABLE IF NOT EXISTS mart_accidents_daily_counts (
  event_date DATE NOT NULL,
  is_weekend BOOLEAN NOT NULL,
  accident_count BIGINT NOT NULL,
  PRIMARY KEY (event_date)
);
CREATE TABLE IF NOT EXISTS mart_weather_severity_slice (
  event_month DATE NOT NULL,
  state CHAR(2) NOT NULL,
  severity SMALLINT NOT NULL,
  weather_condition TEXT NOT NULL,
  accident_count BIGINT NOT NULL,
  PRIMARY KEY (event_month,state,severity,weather_condition)
);
CREATE TABLE IF NOT EXISTS mart_visibility_duration_slice (
  event_month DATE NOT NULL,
  state CHAR(2) NOT NULL,
  severity SMALLINT NOT NULL,
  visibility_band TEXT NOT NULL,
  accident_count BIGINT NOT NULL,
  mean_duration_min DOUBLE PRECISION,
  median_duration_min DOUBLE PRECISION,
  PRIMARY KEY (event_month,state,severity,visibility_band)
);
CREATE TABLE IF NOT EXISTS mart_accidents_time_slice (
  event_month DATE NOT NULL,
  state CHAR(2) NOT NULL,
  severity SMALLINT NOT NULL,
  weekday_num SMALLINT NOT NULL,
  weekday TEXT NOT NULL,
  event_hour SMALLINT NOT NULL,
  is_weekend BOOLEAN NOT NULL,
  accident_count BIGINT NOT NULL,
  PRIMARY KEY (event_month,state,severity,weekday_num,event_hour)
);
CREATE TABLE IF NOT EXISTS mart_accidents_geo_slice (
  event_month DATE NOT NULL,
  state CHAR(2) NOT NULL,
  severity SMALLINT NOT NULL,
  accident_count BIGINT NOT NULL,
  mean_lat DOUBLE PRECISION,
  mean_lng DOUBLE PRECISION,
  PRIMARY KEY (event_month,state,severity)
);
CREATE TABLE IF NOT EXISTS mart_accidents_kpi_slice (
  event_month DATE NOT NULL,
  state CHAR(2) NOT NULL,
  severity SMALLINT NOT NULL,
  accident_count BIGINT NOT NULL,
  duration_count BIGINT NOT NULL,
  avg_duration_min DOUBLE PRECISION,
  PRIMARY KEY (event_month,state,severity)
);
CREATE INDEX IF NOT EXISTS ix_weather_severity ON mart_weather_severity_slice(event_month,state,severity);
CREATE INDEX IF NOT EXISTS ix_time_weekday_hour ON mart_accidents_time(weekday_num, event_hour);
CREATE INDEX IF NOT EXISTS ix_geo_state ON mart_accidents_geo(state);
CREATE INDEX IF NOT EXISTS ix_daily_date ON mart_accidents_daily_counts(event_date);
CREATE INDEX IF NOT EXISTS ix_time_slice_filters ON mart_accidents_time_slice(event_month,state,severity);
CREATE INDEX IF NOT EXISTS ix_visibility_slice_filters ON mart_visibility_duration_slice(event_month,state,severity);
