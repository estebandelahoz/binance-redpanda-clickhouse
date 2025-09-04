import os
import json
import time
import logging
from threading import Event
from websocket import WebSocketApp # type: ignore # 
from confluent_kafka import Producer, KafkaException # type: ignore
import orjson # type: ignore

# Config
SYMBOL = os.getenv("BINANCE_SYMBOL", "btcusdt").lower().strip()
TOPIC = os.getenv("KAFKA_TOPIC", f"trades.{SYMBOL}")
BROKER = os.getenv("KAFKA_BROKER", "redpanda:9092")
LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO").upper()

BINANCE_WS = f"wss://stream.binance.com:9443/ws/{SYMBOL}@trade"

logging.basicConfig(
    level=LOG_LEVEL,
    format="%(asctime)s [%(levelname)s] %(message)s"
)
log = logging.getLogger("binance-producer")

producer_conf = {
    "bootstrap.servers": BROKER,
    "enable.idempotence": True,
    "acks": "all",
    "client.id": f"binance-producer-{SYMBOL}"
}
producer = Producer(producer_conf)

shutdown = Event()

def delivery_report(err, msg):
    if err is not None:
        log.error(f"Delivery failed for record {msg.key()}: {err}")
    else:
        # keep this minimal to avoid huge logs
        pass

def on_message(ws, message: str):
    try:
        # Binance sends a JSON object for trade events
        # Example keys: e,E,s,t,p,q,b,a,T,m,M
        # We'll forward the JSON string as-is to Kafka
        # Convert to canonical JSON (compact) to avoid formatting differences
        obj = json.loads(message)
        payload = orjson.dumps(obj)  # bytes
        # produce; key is symbol to allow partitioning by symbol if desired
        producer.produce(TOPIC, value=payload, key=obj.get("s"), callback=delivery_report)
        producer.poll(0)  # trigger callbacks
    except Exception as e:
        log.exception("Failed to handle incoming message")

def on_error(ws, error):
    log.error(f"WS error: {error}")

def on_close(ws, close_status_code, close_msg):
    log.warning(f"WS closed: code={close_status_code} msg={close_msg}")

def on_open(ws):
    log.info(f"Connected to Binance WS for {SYMBOL}")

def run_ws():
    backoff = 1.0
    while not shutdown.is_set():
        try:
            ws = WebSocketApp(
                BINANCE_WS,
                on_open=on_open,
                on_message=on_message,
                on_error=on_error,
                on_close=on_close,
            )
            ws.run_forever(ping_interval=20, ping_timeout=10)
        except Exception:
            log.exception("WS loop crashed, backing off")
        finally:
            try:
                producer.flush(5)
            except Exception:
                pass
            time.sleep(backoff)
            backoff = min(backoff * 2, 30.0)

if __name__ == "__main__":
    log.info(f"Starting producer: symbol={SYMBOL} topic={TOPIC} broker={BROKER}")
    try:
        run_ws()
    except KeyboardInterrupt:
        log.info("Interrupted by user")
    finally:
        shutdown.set()
        try:
            producer.flush(10)
        except Exception:
            pass
        log.info("Producer stopped")
