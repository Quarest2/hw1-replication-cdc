import os
import json
import time
import socket
from kafka import KafkaConsumer
import psycopg2

KAFKA_SERVER = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
READ_DB_URL = os.getenv('READ_DB_URL', 'postgresql://postgres:postgres@localhost:5434/readdb')

def wait_for_kafka(server, timeout=60):
    host, port = server.split(':')
    port = int(port)
    start = time.time()
    while time.time() - start < timeout:
        try:
            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            sock.settimeout(2)
            result = sock.connect_ex((host, port))
            sock.close()
            if result == 0:
                print(f"Kafka доступна по {server}")
                return True
        except Exception:
            pass
        print(f"Ожидание Kafka {server}...")
        time.sleep(2)
    raise Exception(f"Не удалось подключиться к Kafka {server} за {timeout} секунд")

def connect_db():
    return psycopg2.connect(READ_DB_URL)

def init_db(conn):
    with conn.cursor() as cur:
        cur.execute("""
            CREATE TABLE IF NOT EXISTS orders_read (
                id INTEGER PRIMARY KEY,
                customer VARCHAR(100),
                amount NUMERIC(10,2),
                status VARCHAR(20),
                created_at TIMESTAMP,
                updated_at TIMESTAMP
            );
            CREATE TABLE IF NOT EXISTS orders_read_2 (
                id INTEGER PRIMARY KEY,
                customer VARCHAR(100),
                status VARCHAR(20)
            );
        """)
        conn.commit()

def process_message(record, conn):
    if not record:
        return
    if 'payload' in record:
        record = record['payload']
    op = record.get('__op')
    if op == 'd':
        with conn.cursor() as cur:
            cur.execute("DELETE FROM orders_read WHERE id = %s", (record['id'],))
            cur.execute("DELETE FROM orders_read_2 WHERE id = %s", (record['id'],))
    else:
        id_val = record.get('id')
        customer = record.get('customer')
        status = record.get('status')
        if id_val is None:
            return
        with conn.cursor() as cur:
            cur.execute("""
                INSERT INTO orders_read (id, customer, status, created_at, updated_at)
                VALUES (%s, %s, %s, NULL, NULL)
                ON CONFLICT (id) DO UPDATE SET
                    customer = EXCLUDED.customer,
                    status = EXCLUDED.status
            """, (id_val, customer, status))
            cur.execute("""
                INSERT INTO orders_read_2 (id, customer, status)
                VALUES (%s, %s, %s)
                ON CONFLICT (id) DO UPDATE SET
                    customer = EXCLUDED.customer,
                    status = EXCLUDED.status
            """, (id_val, customer, status))
        conn.commit()

def main():
    wait_for_kafka(KAFKA_SERVER)
    conn = connect_db()
    init_db(conn)

    consumer = KafkaConsumer(
        'cdc.public.orders',
        bootstrap_servers=KAFKA_SERVER,
        value_deserializer=lambda m: json.loads(m.decode('utf-8')),
        auto_offset_reset='earliest',
        enable_auto_commit=True,
        group_id='read-model-updater'
    )
    print("Consumer started, waiting for messages...")
    for msg in consumer:
        print(f"Received: {msg.value}")
        process_message(msg.value, conn)

if __name__ == '__main__':
    main()