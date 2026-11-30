"""Replace PostgreSQL analytics marts from generated local CSVs."""
import csv
import os
from pathlib import Path

ROOT=Path(os.environ.get("PROJECT_ROOT",Path(__file__).resolve().parents[1])).resolve()
TABLES={
 "mart_accidents_overview": ["accident_count","duration_count","avg_duration_min","state_count","min_date","max_date","avg_severity"],
 "mart_weather_severity": ["weather_condition","severity","accident_count"],
 "mart_visibility_duration": ["visibility_band","accident_count","mean_duration_min","median_duration_min"],
 "mart_accidents_time": ["weekday_num","weekday","event_hour","is_weekend","accident_count"],
 "mart_accidents_geo": ["state","accident_count","mean_severity","mean_lat","mean_lng"],
 "mart_infrastructure_severity": ["feature","present","severity","accident_count"],
 "mart_accidents_daily_counts": ["event_date","is_weekend","accident_count"],
 "mart_weather_severity_slice": ["event_month","state","severity","weather_condition","accident_count"],
 "mart_visibility_duration_slice": ["event_month","state","severity","visibility_band","accident_count","mean_duration_min","median_duration_min"],
 "mart_accidents_time_slice": ["event_month","state","severity","weekday_num","weekday","event_hour","is_weekend","accident_count"],
 "mart_accidents_geo_slice": ["event_month","state","severity","accident_count","mean_lat","mean_lng"],
 "mart_accidents_kpi_slice": ["event_month","state","severity","accident_count","duration_count","avg_duration_min"],
}

def main():
 import psycopg2
 required = ["POSTGRES_HOST", "POSTGRES_DB", "POSTGRES_USER", "POSTGRES_PASSWORD"]
 missing = [name for name in required if not os.getenv(name)]
 if missing:
  raise RuntimeError(f"Set PostgreSQL connection variables explicitly; missing: {', '.join(missing)}")
 conn=psycopg2.connect(host=os.getenv("POSTGRES_HOST","localhost"),port=os.getenv("POSTGRES_PORT","5432"),
   dbname=os.environ["POSTGRES_DB"],user=os.environ["POSTGRES_USER"],password=os.environ["POSTGRES_PASSWORD"])
 try:
  with conn,conn.cursor() as cur:
   cur.execute((ROOT/"sql/schema.sql").read_text(encoding="utf-8"))
   for table,cols in TABLES.items():
    path=ROOT/"data/analytics"/(table+".csv")
    if not path.exists(): raise FileNotFoundError(f"Gold CSV missing: {path}")
    cur.execute(f'TRUNCATE TABLE "{table}"')
    with path.open("r",encoding="utf-8",newline="") as stream:
     cur.copy_expert(f'COPY "{table}" ({", ".join(cols)}) FROM STDIN WITH (FORMAT CSV, HEADER TRUE, NULL \'\')',stream)
    cur.execute(f'SELECT count(*) FROM "{table}"')
    print(f"{table}: {cur.fetchone()[0]} rows")
 finally: conn.close()

if __name__=="__main__": main()
