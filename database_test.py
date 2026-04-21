import time
import psycopg2
from psycopg2.extras import RealDictCursor

DB_CONFIG = {
    "host": "localhost",
    "port": 5432,
    "dbname": "yrtsp",
    "user": "postgres",
    "password": "pgpass",
}

def load_master_log_for_test(start_id=1, end_id=1000):
    conn = psycopg2.connect(**DB_CONFIG)
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute(
                """
                SELECT id, time, name, employee_id, action_label, action_score,
                       auth_score, last_auth_time, channels, status,
                       proximity, nearby_objects
                FROM master_log
                WHERE id BETWEEN %s AND %s
                ORDER BY id ASC
                """,
                (start_id, end_id),
            )
            return cur.fetchall()
    finally:
        conn.close()

def replay_rows(rows, interval_sec=0.3):
    for row in rows:
        full_row = {}
        for key, value in row.items():
            if hasattr(value, "isoformat"):
                full_row[key] = value.isoformat()
            else:
                full_row[key] = value

        print(full_row)
        time.sleep(interval_sec)


if __name__ == "__main__":
    rows = load_master_log_for_test(1, 1000)
    replay_rows(rows, interval_sec=0.3)
