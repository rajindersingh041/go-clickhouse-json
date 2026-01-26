from flask import Flask, request, jsonify
import pandas as pd
from datetime import datetime
import clickhouse_connect
import os

app = Flask(__name__)

# ClickHouse connection from environment variables
client = clickhouse_connect.get_client(
    host=os.getenv("CLICKHOUSE_HOST", "localhost"),
    port=int(os.getenv("CLICKHOUSE_PORT", 8123)),
    username=os.getenv("CLICKHOUSE_USER", "myuser"),
    password=os.getenv("CLICKHOUSE_PASSWORD", "mypassword"),
    database=os.getenv("CLICKHOUSE_DB", "mydatabase"),
)


# Create table if it doesn't exist
def init_table():
    create_table_sql = """
    CREATE TABLE IF NOT EXISTS chartd_data_flat (
        event_id UUID,
        inserted_at DateTime,
        timestamp DateTime,
        nifty Float64,
        nifty_change_percent Float64,
        spot Float64,
        spot_change_percent Float64,
        future_price Float64,
        future_change_percent Float64,
        future_volume UInt64,
        call_oi UInt64,
        put_oi UInt64,
        futures_oi UInt64,
        call_oi_change Int64,
        put_oi_change Int64,
        future_oi_change Int64,
        pcr Float64,
        pcr_expiry String,
        max_pain Float64,
        max_pain_expiry String,
        atm_iv Float64,
        atm_iv_change Float64,
        iv_atm_strike Float64,
        atm_iv_expiry String,
        indiavix_price Float64,
        indiavix_price_change Float64,
        ivp Float64,
        ivp_atm_strike Float64,
        ivp_expiry String,
        straddle_expiry String,
        straddle_atm_strike Float64,
        straddle_ltp Float64,
        straddle_ltp_change Float64
    ) ENGINE = MergeTree()
    PARTITION BY toYYYYMM(timestamp)
    ORDER BY (timestamp, event_id)
    """
    client.command(create_table_sql)
    print("Table initialized successfully")


# Initialize table on startup
init_table()


def flatten_chartd_data(event_id, inserted_at, payload):
    """Flatten nested JSON into rows"""
    rows = []

    chartd_data = payload.get("chartd_data", {})

    for timestamp_key, timestamp_data in chartd_data.items():
        # Extract rolling_atm_straddle (nested dict)
        straddle = timestamp_data.get("rolling_atm_straddle", {})
        straddle_expiry = list(straddle.keys())[0] if straddle else None
        straddle_data = straddle.get(straddle_expiry, {}) if straddle_expiry else {}

        row = {
            "event_id": event_id,
            "inserted_at": pd.to_datetime(inserted_at),
            "timestamp": pd.to_datetime(timestamp_key),
            "nifty": timestamp_data.get("nifty"),
            "nifty_change_percent": timestamp_data.get("nifty_change_percent"),
            "spot": timestamp_data.get("spot"),
            "spot_change_percent": timestamp_data.get("spot_change_percent"),
            "future_price": timestamp_data.get("price", {}).get("future"),
            "future_change_percent": timestamp_data.get("price", {}).get(
                "future_change_percent"
            ),
            "future_volume": timestamp_data.get("volume", {}).get("future"),
            "call_oi": timestamp_data.get("oi_options", {}).get("call_oi"),
            "put_oi": timestamp_data.get("oi_options", {}).get("put_oi"),
            "futures_oi": timestamp_data.get("oi_futures", {}).get("futures_oi"),
            "call_oi_change": timestamp_data.get("oi_change_options", {}).get(
                "call_oi_change"
            ),
            "put_oi_change": timestamp_data.get("oi_change_options", {}).get(
                "put_oi_change"
            ),
            "future_oi_change": timestamp_data.get("oi_change_futures", {}).get(
                "future_oi_change"
            ),
            "pcr": timestamp_data.get("pcr_data", {}).get("pcr"),
            "pcr_expiry": timestamp_data.get("pcr_data", {}).get("automatic_expiry"),
            "max_pain": timestamp_data.get("max_pain_data", {}).get("max_pain"),
            "max_pain_expiry": timestamp_data.get("max_pain_data", {}).get(
                "automatic_expiry"
            ),
            "atm_iv": timestamp_data.get("iv", {}).get("atm_iv"),
            "atm_iv_change": timestamp_data.get("iv", {}).get("atm_iv_change"),
            "iv_atm_strike": timestamp_data.get("iv", {}).get("atm_strike"),
            "atm_iv_expiry": timestamp_data.get("iv", {}).get("atm_iv_expiry"),
            "indiavix_price": timestamp_data.get("indiavix", {}).get("indiavix_price"),
            "indiavix_price_change": timestamp_data.get("indiavix", {}).get(
                "indiavix_price_change"
            ),
            "ivp": timestamp_data.get("ivp", {}).get("ivp"),
            "ivp_atm_strike": timestamp_data.get("ivp", {}).get("atm_strike"),
            "ivp_expiry": timestamp_data.get("ivp", {}).get("expiry"),
            "straddle_expiry": straddle_expiry,
            "straddle_atm_strike": straddle_data.get("atm_strike"),
            "straddle_ltp": straddle_data.get("ltp"),
            "straddle_ltp_change": straddle_data.get("ltp_change"),
        }
        rows.append(row)

    return pd.DataFrame(rows)


@app.route("/health", methods=["GET"])
def health():
    return jsonify({"status": "healthy"}), 200


@app.route("/ingest", methods=["POST"])
def ingest():
    try:
        data = request.json

        event_id = data.get("event_id")
        timestamp = data.get("timestamp")
        payload = data.get("payload", {})

        # Flatten the data
        df = flatten_chartd_data(event_id, timestamp, payload)

        if df.empty:
            return jsonify({"status": "no data"}), 200

        # Insert into ClickHouse
        client.insert_df("chartd_data_flat", df)

        print(f"Inserted {len(df)} rows successfully")
        return jsonify({"status": "success", "rows": len(df)}), 200

    except Exception as e:
        print(f"Error: {str(e)}")
        return jsonify({"status": "error", "message": str(e)}), 500


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=5000, debug=True)
