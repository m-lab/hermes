"""Print TiB billed to the current America/Los_Angeles day. 0.0 on any failure."""

from google.cloud import bigquery

try:
    c = bigquery.Client(project="mlab-collaboration")
    q = """
      SELECT ROUND(SUM(total_bytes_billed)/POW(1024,4), 3) AS tib
      FROM `mlab-collaboration.region-us.INFORMATION_SCHEMA.JOBS_BY_USER`
      WHERE creation_time > TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 2 DAY)
        AND job_type = "QUERY"
        AND DATE(creation_time, "America/Los_Angeles")
            = CURRENT_DATE("America/Los_Angeles")
    """
    print(list(c.query(q).result())[0].tib or 0.0)
except Exception:
    print(0.0)
