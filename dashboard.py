import json
import os
import queue
import threading
import time
from collections import deque
from datetime import datetime
from typing import Any

import pandas as pd
import streamlit as st
import websocket
from streamlit_autorefresh import st_autorefresh


DEFAULT_WS_URL = os.getenv("DASHBOARD_WS_URL", "ws://127.0.0.1:8766")
DEFAULT_MAX_ROWS = int(os.getenv("DASHBOARD_MAX_ROWS", "300"))


class DashboardReceiver:
    def __init__(self) -> None:
        self.rows = deque(maxlen=DEFAULT_MAX_ROWS)
        self.message_queue: queue.Queue[dict[str, Any]] = queue.Queue()
        self.lock = threading.Lock()
        self.stop_event = threading.Event()
        self.worker_thread: threading.Thread | None = None
        self.ws_app: websocket.WebSocketApp | None = None
        self.max_rows = DEFAULT_MAX_ROWS
        self.current_ws_url = DEFAULT_WS_URL
        self.status = {
            "state": "stopped",
            "last_error": "",
            "last_message_time": None,
            "total_received": 0,
            "ws_url": DEFAULT_WS_URL,
        }

    def update_status(self, **kwargs: Any) -> None:
        with self.lock:
            self.status.update(kwargs)

    def get_status_copy(self) -> dict[str, Any]:
        with self.lock:
            return dict(self.status)

    def set_max_rows(self, max_rows: int) -> None:
        with self.lock:
            self.max_rows = max_rows
            trimmed = list(self.rows)[-max_rows:]
            self.rows = deque(trimmed, maxlen=max_rows)

    def clear_rows(self) -> None:
        with self.lock:
            self.rows = deque(maxlen=self.max_rows)
            self.status["total_received"] = 0
            self.status["last_message_time"] = None
            self.status["last_error"] = ""

        self.message_queue = queue.Queue()

    def normalize_for_storage(self, payload: dict[str, Any]) -> dict[str, Any]:
        result: dict[str, Any] = {}
        for key, value in payload.items():
            if isinstance(value, (dict, list)):
                result[key] = json.dumps(value, ensure_ascii=False)
            else:
                result[key] = value
        result["_received_at"] = datetime.now().isoformat(timespec="seconds")
        return result

    def _worker(self, url: str) -> None:
        def on_open(ws_app: websocket.WebSocketApp) -> None:
            self.ws_app = ws_app
            self.update_status(state="connected", last_error="", ws_url=url)

        def on_message(_ws_app: websocket.WebSocketApp, message: str) -> None:
            try:
                payload = json.loads(message)
            except json.JSONDecodeError:
                payload = {"raw_message": message}

            self.message_queue.put(self.normalize_for_storage(payload))
            with self.lock:
                self.status["last_message_time"] = datetime.now().isoformat(timespec="seconds")
                self.status["total_received"] += 1
                self.status["state"] = "connected"

        def on_error(_ws_app: websocket.WebSocketApp, error: Any) -> None:
            self.update_status(state="error", last_error=str(error))

        def on_close(_ws_app: websocket.WebSocketApp, close_status_code: Any, close_msg: Any) -> None:
            if self.stop_event.is_set():
                self.update_status(state="stopped")
            else:
                self.update_status(
                    state="reconnecting",
                    last_error=f"연결 종료(code={close_status_code}, msg={close_msg})",
                )

        while not self.stop_event.is_set():
            app = websocket.WebSocketApp(
                url,
                on_open=on_open,
                on_message=on_message,
                on_error=on_error,
                on_close=on_close,
            )
            self.ws_app = app

            try:
                app.run_forever(ping_interval=20, ping_timeout=10)
            except Exception as exc:
                self.update_status(state="error", last_error=str(exc))

            if self.stop_event.is_set():
                break

            self.update_status(state="reconnecting")
            time.sleep(2)

        self.ws_app = None

    def start(self, url: str) -> None:
        self.stop()

        self.stop_event = threading.Event()
        self.message_queue = queue.Queue()
        self.current_ws_url = url
        self.update_status(
            state="connecting",
            last_error="",
            last_message_time=None,
            total_received=0,
            ws_url=url,
        )

        worker = threading.Thread(
            target=self._worker,
            args=(url,),
            name="dashboard-websocket-worker",
            daemon=True,
        )
        self.worker_thread = worker
        worker.start()

    def stop(self) -> None:
        worker = self.worker_thread
        if worker and worker.is_alive():
            self.stop_event.set()
            if self.ws_app is not None:
                try:
                    self.ws_app.close()
                except Exception:
                    pass
            worker.join(timeout=1.0)

        self.worker_thread = None
        self.ws_app = None
        self.update_status(state="stopped")

    def drain_messages(self) -> None:
        drained_rows: list[dict[str, Any]] = []
        while True:
            try:
                drained_rows.append(self.message_queue.get_nowait())
            except queue.Empty:
                break

        if not drained_rows:
            return

        with self.lock:
            for row in drained_rows:
                self.rows.append(row)

    def make_dataframe(self) -> pd.DataFrame:
        with self.lock:
            if not self.rows:
                return pd.DataFrame()
            df = pd.DataFrame(list(self.rows))

        preferred_order = [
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
            "_received_at",
        ]
        remaining = [col for col in df.columns if col not in preferred_order]
        ordered = [col for col in preferred_order if col in df.columns] + remaining
        return df[ordered]


@st.cache_resource
def get_receiver() -> DashboardReceiver:
    return DashboardReceiver()


def render_metrics(df: pd.DataFrame, receiver: DashboardReceiver) -> None:
    latest = df.iloc[-1] if not df.empty else pd.Series(dtype="object")

    def safe_number(series: pd.Series) -> float | None:
        if series.empty:
            return None
        numeric = pd.to_numeric(series, errors="coerce").dropna()
        if numeric.empty:
            return None
        return float(numeric.mean())

    avg_action = safe_number(df.get("action_score", pd.Series(dtype="float")))
    avg_auth = safe_number(df.get("auth_score", pd.Series(dtype="float")))

    status = receiver.get_status_copy()

    col1, col2, col3, col4 = st.columns(4)
    col1.metric("수신 건수", f"{len(df)} / {receiver.max_rows}")
    col2.metric("최근 ID", str(latest.get("id", "-")) if not df.empty else "-")
    col3.metric("평균 action_score", f"{avg_action:.3f}" if avg_action is not None else "-")
    col4.metric("총 누적 수신", str(status.get("total_received", 0)))


def render_charts(df: pd.DataFrame) -> None:
    left, right = st.columns(2)

    with left:
        st.subheader("상태 분포")
        if "status" in df.columns and not df["status"].dropna().empty:
            status_counts = df["status"].astype(str).value_counts()
            st.bar_chart(status_counts)
        else:
            st.info("status 컬럼 데이터가 아직 없습니다.")

    with right:
        st.subheader("행동 라벨 분포")
        if "action_label" in df.columns and not df["action_label"].dropna().empty:
            action_counts = df["action_label"].astype(str).value_counts().head(10)
            st.bar_chart(action_counts)
        else:
            st.info("action_label 컬럼 데이터가 아직 없습니다.")

    if "action_score" in df.columns:
        st.subheader("action_score 추이")
        score_df = df[["action_score"]].copy()
        score_df["action_score"] = pd.to_numeric(score_df["action_score"], errors="coerce")
        score_df = score_df.dropna()
        if not score_df.empty:
            score_df = score_df.reset_index(drop=True)
            st.line_chart(score_df)
        else:
            st.info("action_score를 숫자로 변환할 수 있는 데이터가 없습니다.")


def render_latest_payload(df: pd.DataFrame) -> None:
    st.subheader("최근 수신 원본")
    if df.empty:
        st.info("아직 수신된 데이터가 없습니다.")
        return

    latest = df.iloc[-1].to_dict()
    st.json(latest)


def render_table(df: pd.DataFrame) -> None:
    st.subheader("최근 수신 테이블")
    if df.empty:
        st.info("표시할 데이터가 없습니다.")
        return

    display_df = df.copy()
    for time_col in ["time", "last_auth_time", "_received_at"]:
        if time_col in display_df.columns:
            display_df[time_col] = display_df[time_col].astype(str)

    st.dataframe(display_df.iloc[::-1], use_container_width=True, hide_index=True)


def sidebar_controls(receiver: DashboardReceiver) -> None:
    st.sidebar.header("연결 설정")

    ws_url = st.sidebar.text_input(
        "WebSocket URL",
        value=receiver.current_ws_url,
        help="예: ws://127.0.0.1:8766",
    )

    max_rows = st.sidebar.slider(
        "보관할 최근 행 수",
        min_value=50,
        max_value=2000,
        value=receiver.max_rows,
        step=50,
    )
    receiver.set_max_rows(max_rows)

    col1, col2 = st.sidebar.columns(2)
    if col1.button("연결 시작/재연결", use_container_width=True):
        receiver.start(ws_url)

    if col2.button("연결 중지", use_container_width=True):
        receiver.stop()

    if st.sidebar.button("수신 데이터 비우기", use_container_width=True):
        receiver.clear_rows()

    st.sidebar.divider()

    status = receiver.get_status_copy()
    st.sidebar.write(f"**상태**: {status.get('state', '-')}")
    st.sidebar.write(f"**현재 URL**: {status.get('ws_url', '-')}")
    st.sidebar.write(f"**마지막 수신 시각**: {status.get('last_message_time', '-')}")
    st.sidebar.write(f"**누적 수신 건수**: {status.get('total_received', 0)}")
    if status.get("last_error"):
        st.sidebar.error(status["last_error"])

    if receiver.worker_thread is None:
        st.sidebar.info("아직 연결이 시작되지 않았습니다. 버튼을 눌러 연결하세요.")


def main() -> None:
    st.set_page_config(page_title="Master Log Dashboard", layout="wide")
    receiver = get_receiver()

    st.title("Master Log WebSocket Dashboard")
    st.caption(
        "master_log 리플레이 서버(ws://127.0.0.1:8766 기본값)에서 브로드캐스트되는 "
        "JSON 메시지를 받아 최근 데이터와 상태를 시각화합니다."
    )

    sidebar_controls(receiver)

    st_autorefresh(interval=1000, key="dashboard_autorefresh")

    receiver.drain_messages()
    df = receiver.make_dataframe()

    render_metrics(df, receiver)
    st.divider()
    render_charts(df)
    st.divider()
    render_latest_payload(df)
    st.divider()
    render_table(df)
    st.divider()


if __name__ == "__main__":
    main()
