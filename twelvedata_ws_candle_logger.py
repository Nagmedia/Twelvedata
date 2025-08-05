import websocket
import json
import pandas as pd
import threading
from datetime import datetime, timezone
import time
import requests
import os
from config import TWELVE_DATA_API_KEY, SYMBOL 

CSV_PATH = "twelvedata_ws_candles.csv"
tick_buffer = []
current_minute = None

# --- Configuration for Retries ---
MAX_RETRIES = 5
RETRY_DELAY_SECONDS = 5

def aggregate_ticks_to_candle(ticks):
    if not ticks:
        return None

    df = pd.DataFrame(ticks)
    df.sort_values("timestamp", inplace=True)

    o = df.iloc[0]["price"]
    h = df["price"].max()
    l = df["price"].min()
    c = df.iloc[-1]["price"]
    ts = df.iloc[0]["timestamp"].replace(second=0, microsecond=0)

    return {
        "Timestamp": ts,
        "Open": o,
        "High": h,
        "Low": l,
        "Close": c,
        "Volume": 0
    }

def append_candle_to_csv(candle):
    df = pd.DataFrame([candle])
    write_header = not os.path.exists(CSV_PATH)
    df.to_csv(CSV_PATH, mode="a", header=write_header, index=False)
    print(f"✅ Candle saved: {candle}")

def on_message(ws, message):
    global tick_buffer, current_minute

    try:
        data = json.loads(message)
    except json.JSONDecodeError:
        print(f"⚠️ Could not parse message: {message}")
        return

    if data.get("event") != "price":
        print(f"📥 Non-price message: {data}")
        return

    try:
        price = float(data["price"])
        ts = datetime.fromtimestamp(data["timestamp"], timezone.utc)
    except (ValueError, KeyError) as e:
        print(f"❌ Error parsing price or timestamp from message: {data}. Error: {e}")
        return

    tick = {"price": price, "timestamp": ts}
    tick_buffer.append(tick)

    tick_minute = ts.replace(second=0, microsecond=0)

    if current_minute is None:
        current_minute = tick_minute

    if tick_minute > current_minute:
        candle = aggregate_ticks_to_candle(tick_buffer)
        if candle:
            append_candle_to_csv(candle)

        tick_buffer = [tick]
        current_minute = tick_minute

def on_open(ws):
    print("✅ WebSocket opened.")
    payload = {
        "action": "subscribe",
        "params": {
            "symbols": SYMBOL  
        }
    }
    ws.send(json.dumps(payload))
    print(f"📩 Subscribed to {SYMBOL}.")

def on_error(ws, error):
    print(f"❌ WebSocket error: {error}")

def on_close(ws, code, reason):
    print(f"🔌 WebSocket closed: {code} - {reason}")

def run_ws():
    ws_url = f"wss://ws.twelvedata.com/v1/quotes/price?apikey={TWELVE_DATA_API_KEY}"
    while True:
        try:
            print("Attempting to connect to WebSocket...")
            ws = websocket.WebSocketApp(
                ws_url,
                on_open=on_open,
                on_message=on_message,
                on_error=on_error,
                on_close=on_close
            )
            ws.run_forever()
        except Exception as e:
            print(f"WebSocket connection failed: {e}. Retrying in {RETRY_DELAY_SECONDS} seconds...")
            time.sleep(RETRY_DELAY_SECONDS)

def get_last_complete_candle():
    for attempt in range(MAX_RETRIES):
        try:
            if not os.path.exists(CSV_PATH):
                print(f"[WARNING] {CSV_PATH} not found. Attempt {attempt + 1}/{MAX_RETRIES}.")
                time.sleep(RETRY_DELAY_SECONDS)
                continue

            df = pd.read_csv(CSV_PATH)
            if df.empty:
                print(f"[WARNING] {CSV_PATH} is empty. Attempt {attempt + 1}/{MAX_RETRIES}.")
                time.sleep(RETRY_DELAY_SECONDS)
                continue

            df["Timestamp"] = pd.to_datetime(df["Timestamp"])
            df = df.sort_values("Timestamp")
            last_candle = df.iloc[-1].copy()
            
            # Format timestamp to match API candles
            last_candle["Timestamp"] = last_candle["Timestamp"].strftime("%d-%m-%Y %H:%M")
            
            return last_candle.to_dict()
        except Exception as e:
            print(f"[ERROR] get_last_complete_candle() failed on attempt {attempt + 1}/{MAX_RETRIES}: {e}")
            time.sleep(RETRY_DELAY_SECONDS)
    print(f"[ERROR] get_last_complete_candle() failed after {MAX_RETRIES} attempts.")
    return None

def get_recent_candles_from_12data(symbol="EUR/USD", interval="1min", limit=50):
    for attempt in range(MAX_RETRIES):
        try:
            url = (
                f"https://api.twelvedata.com/time_series?"
                f"symbol={symbol}&interval={interval}&outputsize={limit}&apikey={TWELVE_DATA_API_KEY}"
            )
            response = requests.get(url)
            response.raise_for_status() # Raise an exception for HTTP errors
            data = response.json()

            if "values" not in data:
                print(f"❌ Failed to get values from TwelveData on attempt {attempt + 1}/{MAX_RETRIES}: {data}")
                time.sleep(RETRY_DELAY_SECONDS)
                continue

            df = pd.DataFrame(data["values"])
            df.columns = [col.capitalize() for col in df.columns]
            df.rename(columns={"Datetime": "Timestamp"}, inplace=True)
            df["Timestamp"] = pd.to_datetime(df["Timestamp"])
            df = df.sort_values("Timestamp")

            # Data validation for numeric columns
            for col in ["Open", "High", "Low", "Close"]:
                df[col] = pd.to_numeric(df[col], errors="coerce")
            df.dropna(subset=["Open", "High", "Low", "Close"], inplace=True)

            df["Volume"] = 0  # placeholder volume
            return df
        except requests.exceptions.RequestException as e:
            print(f"❌ HTTP Request error on attempt {attempt + 1}/{MAX_RETRIES}: {e}")
            time.sleep(RETRY_DELAY_SECONDS)
        except (json.JSONDecodeError, KeyError, ValueError) as e:
            print(f"❌ Data parsing error on attempt {attempt + 1}/{MAX_RETRIES}: {e}")
            time.sleep(RETRY_DELAY_SECONDS)
        except Exception as e:
            print(f"❌ An unexpected error occurred on attempt {attempt + 1}/{MAX_RETRIES}: {e}")
            time.sleep(RETRY_DELAY_SECONDS)
    print(f"❌ get_recent_candles_from_12data() failed after {MAX_RETRIES} attempts.")
    return pd.DataFrame()

if __name__ == "__main__":
    print("📡 Starting TwelveData WebSocket candle logger...")
    threading.Thread(target=run_ws, daemon=True).start()

    while True:
        print(f"🕒 System UTC Time: {datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%S')}")
        time.sleep(60)