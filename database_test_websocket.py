import asyncio
import json
from datetime import datetime
import psycopg2
import websockets
from psycopg2.extras import RealDictCursor


DB_CONFIG = {
    "host": "localhost",
    "port": 5432,
    "dbname": "yrtsp",
    "user": "postgres",
    "password": "pgpass",
}

# 테스트용으로 읽어올 master_log ID 범위입니다.
START_ID = 1
END_ID = 1000

# 각 row를 몇 초 간격으로 보낼지 설정합니다.
INTERVAL_SEC = 0.3

# WebSocket 서버가 바인딩될 주소/포트입니다.
# 같은 PC에서 테스트하면 ws://localhost:8766(현재 세종대 웹소켓포트)
# 다른 PC에서 테스트하면 ws://<서버IP>:8766(현재 세종대 웹소켓포트)
WS_HOST = "0.0.0.0"
WS_PORT = 8766

# 대시보드로 보낼 컬럼 목록입니다.
# 필요한 컬럼만 남기거나, 아래 리스트에 컬럼명을 추가해서 쉽게 조정할 수 있습니다.
#
# 예:
# - id, time, name만 보내고 싶으면 ["id", "time", "name"]
# - 전체를 보내고 싶으면 None 으로 바꾸면 됩니다.
SEND_COLUMNS = [
    "id",
    "key",
    "time",
    "name",
    "employee_id",
    "action_label",
    "action_score",
    "auth_score",
    "last_auth_time",
    "channels",
    "status",
    "proximity",
    "nearby_objects",
]

# SEND_COLUMNS = None  # master_log의 전체 컬럼을 모두 보내려면 이 줄을 사용하세요.

WS_CLIENTS = set()


def load_master_log_for_test(start_id=START_ID, end_id=END_ID):
    conn = psycopg2.connect(**DB_CONFIG)
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute(
                """
                SELECT *
                FROM master_log
                WHERE id BETWEEN %s AND %s
                ORDER BY id ASC
                """,
                (start_id, end_id),
            )
            return cur.fetchall()
    finally:
        conn.close()


def normalize_row(row):
    """datetime/JSON 등을 WebSocket으로 보내기 쉬운 dict로 변환합니다."""
    result = {}
    for key, value in row.items():
        if isinstance(value, datetime):
            result[key] = value.isoformat()
        else:
            result[key] = value
    return result


def build_payload(row):
    """보내고 싶은 컬럼만 골라서 payload를 만듭니다."""
    normalized = normalize_row(row)

    if SEND_COLUMNS is None:
        return normalized

    payload = {}
    for column in SEND_COLUMNS:
        payload[column] = normalized.get(column)
    return payload


async def broadcast(message):
    """연결된 모든 WebSocket 클라이언트에게 같은 메시지를 전송합니다."""
    if not WS_CLIENTS:
        return

    disconnected = set()
    for ws in WS_CLIENTS:
        try:
            await ws.send(message)
        except Exception:
            disconnected.add(ws)

    for ws in disconnected:
        WS_CLIENTS.discard(ws)


async def replay_rows_forever(rows, interval_sec=INTERVAL_SEC):
    """
    1~1000까지 순차 전송하고,
    END_ID에 도달하면 다시 START_ID로 돌아가 무한 반복합니다.
    """
    if not rows:
        print("No rows found in master_log for the configured range.", flush=True)
        return

    while True:
        for row in rows:
            payload = build_payload(row)
            message = json.dumps(payload, ensure_ascii=False)

            # 서버 콘솔에서도 현재 어떤 데이터가 나가는지 확인할 수 있게 출력합니다.
            print(message, flush=True)

            await broadcast(message)
            await asyncio.sleep(interval_sec)


async def ws_handler(websocket):
    """대시보드나 테스트 클라이언트가 붙는 WebSocket 핸들러입니다."""
    WS_CLIENTS.add(websocket)
    print(f"Client connected. total={len(WS_CLIENTS)}", flush=True)
    try:
        async for _message in websocket:
            # 현재는 클라이언트에서 보내는 메시지를 사용하지 않지만,
            # 연결 유지용 ping/pong 또는 제어 메시지 확장 지점으로 남겨둡니다.
            pass
    except websockets.exceptions.ConnectionClosed:
        pass
    finally:
        WS_CLIENTS.discard(websocket)
        print(f"Client disconnected. total={len(WS_CLIENTS)}", flush=True)


async def main():
    rows = load_master_log_for_test(START_ID, END_ID)
    print(
        f"Loaded {len(rows)} rows from master_log (id {START_ID}~{END_ID}).",
        flush=True,
    )
    print(f"WebSocket replay server listening on ws://{WS_HOST}:{WS_PORT}", flush=True)

    async with websockets.serve(ws_handler, WS_HOST, WS_PORT):
        await replay_rows_forever(rows, INTERVAL_SEC)


if __name__ == "__main__":
    asyncio.run(main())
