import time
import os
import sqlite3
import pika
import json
import logging
import random # Import random for simulating loss
import threading # Import threading for background task
from datetime import datetime, timedelta # For checking timestamps
from prometheus_client import start_http_server, Counter, Histogram # Import Prometheus client parts

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

# Configuration
METRICS_PORT = int(os.getenv("METRICS_PORT", 8000))
RABBITMQ_HOST = os.getenv("RABBITMQ_SERVICE_HOST", "rabbitmq-service")
RABBITMQ_PORT = int(os.getenv("RABBITMQ_SERVICE_PORT_AMQP", 5672))
RABBITMQ_QUEUE = 'edge_to_central'
SQLITE_DB_PATH = "/data/edge.db"
DEVICE_ID = os.getenv("DEVICE_ID", "edge-device-01") # Identify the edge device
SIMULATE_LATENCY_MS = int(os.getenv("SIMULATE_LATENCY_MS", 100)) # Default 100ms
SIMULATE_PACKET_LOSS_PERCENT = float(os.getenv("SIMULATE_PACKET_LOSS_PERCENT", 5.0)) # Default 5%
RESEND_INTERVAL_SECONDS = int(os.getenv("RESEND_INTERVAL_SECONDS", 60))
RESEND_AGE_THRESHOLD_MINUTES = int(os.getenv("RESEND_AGE_THRESHOLD_MINUTES", 2))
# --- Network Outage Simulation Config ---
SIMULATE_NETWORK_OUTAGE_ENABLED = os.getenv("SIMULATE_NETWORK_OUTAGE_ENABLED", "false").lower() == "true"
SIMULATE_ONLINE_DURATION_SECONDS = int(os.getenv("SIMULATE_ONLINE_DURATION_SECONDS", 300)) # Default 5 mins online
SIMULATE_OUTAGE_DURATION_SECONDS = int(os.getenv("SIMULATE_OUTAGE_DURATION_SECONDS", 120)) # Default 2 mins offline

# Prometheus Metrics Definitions
SQLITE_INSERTS_TOTAL = Counter('edge_sqlite_inserts_total', 'Total number of records inserted into edge SQLite DB', ['device_id'])
MQ_PUBLISH_TOTAL = Counter('edge_mq_publish_total', 'Total number of messages published to RabbitMQ', ['device_id'])
MQ_PUBLISH_FAILURES_TOTAL = Counter('edge_mq_publish_failures_total', 'Total number of failed attempts to publish to RabbitMQ', ['device_id'])
SQLITE_INSERT_DURATION = Histogram('edge_sqlite_insert_duration_seconds', 'Histogram of SQLite insert duration', ['device_id'])
MQ_PUBLISH_DURATION = Histogram('edge_mq_publish_duration_seconds', 'Histogram of RabbitMQ publish duration', ['device_id'])
STALE_RECORDS_FOUND_TOTAL = Counter('edge_stale_records_found_total', 'Total number of potentially unsent records found for retry', ['device_id'])
RESENT_MESSAGES_TOTAL = Counter('edge_resent_messages_total', 'Total number of messages re-published', ['device_id'])
RESEND_FAILURES_TOTAL = Counter('edge_resend_failures_total', 'Total number of failures during message resend attempts', ['device_id'])
# --- New Metrics for Outage Tracking ---
NETWORK_OUTAGE_SECONDS_TOTAL = Counter('edge_network_outage_seconds_total', 'Total seconds spent in simulated network outage', ['device_id'])
RECORDS_BUFFERED_DURING_OUTAGE_TOTAL = Counter('edge_records_buffered_during_outage_total', 'Total records written to SQLite during simulated network outage', ['device_id'])

def connect_rabbitmq():
    while True:
        try:
            logging.info(f"Connecting to RabbitMQ at {RABBITMQ_HOST}:{RABBITMQ_PORT}...")
            connection = pika.BlockingConnection(pika.ConnectionParameters(host=RABBITMQ_HOST, port=RABBITMQ_PORT))
            channel = connection.channel()
            channel.queue_declare(queue=RABBITMQ_QUEUE, durable=True) # Declare durable queue
            logging.info("RabbitMQ connected and queue declared.")
            return connection, channel
        except pika.exceptions.AMQPConnectionError as e:
            logging.error(f"RabbitMQ connection failed: {e}. Retrying in 5 seconds...")
            time.sleep(5)

def connect_sqlite():
    logging.info(f"Connecting to SQLite DB at {SQLITE_DB_PATH}...")
    # Ensure directory exists
    data_dir = os.path.dirname(SQLITE_DB_PATH)
    if not os.path.exists(data_dir):
        os.makedirs(data_dir)
        logging.info(f"Created directory {data_dir}")
    conn = sqlite3.connect(SQLITE_DB_PATH)
    logging.info("SQLite connected.")
    return conn

def init_db(conn):
    try:
        cursor = conn.cursor()
        # Create table if it doesn't exist
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS sensor_data (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                device_id TEXT NOT NULL,
                timestamp DATETIME DEFAULT CURRENT_TIMESTAMP,
                temperature REAL,
                humidity REAL,
                sent_to_mq BOOLEAN DEFAULT 0
            )
        ''')
        conn.commit()
        logging.info("SQLite table 'sensor_data' initialized.")
    except sqlite3.Error as e:
        logging.error(f"Error initializing SQLite DB: {e}")
        raise

def resend_unsent_messages():
    """Periodically checks for old, unsent messages and tries to resend them."""
    global mq_conn, mq_channel # Still need global MQ connection
    logging.info("Starting background resend check thread...")
    
    # Get a DB connection specific to this thread
    db_conn_resend = None
    
    while True:
        time.sleep(RESEND_INTERVAL_SECONDS)
        logging.debug("Checking for stale unsent messages...")
        try:
            # Connect to DB if not connected or connection is closed
            if db_conn_resend is None:
                 try:
                     db_conn_resend = connect_sqlite()
                     logging.info("Resend thread connected to SQLite.")
                 except Exception as e_conn:
                     logging.error(f"Resend thread failed to connect to SQLite: {e_conn}")
                     continue # Skip this cycle if DB connection fails

            threshold_time = datetime.now() - timedelta(minutes=RESEND_AGE_THRESHOLD_MINUTES)
            threshold_str = threshold_time.strftime('%Y-%m-%d %H:%M:%S')
            
            # Use the thread-specific connection
            cursor = db_conn_resend.cursor()
            cursor.execute(
                "SELECT id, device_id, timestamp, temperature, humidity FROM sensor_data WHERE sent_to_mq = 0 AND timestamp < ? ORDER BY timestamp",
                (threshold_str,)
            )
            stale_records = cursor.fetchall()
            cursor.close() # Close cursor after fetching
            
            if stale_records:
                logging.warning(f"Found {len(stale_records)} stale record(s) older than {threshold_str} to resend.")
                STALE_RECORDS_FOUND_TOTAL.labels(device_id=DEVICE_ID).inc(len(stale_records))
                
                for record in stale_records:
                    record_id, device_id, timestamp, temperature, humidity = record
                    logging.info(f"Attempting to resend record ID: {record_id}")
                    message_body = json.dumps({
                        'record_id': record_id,
                        'device_id': device_id,
                        'timestamp': timestamp,
                        'temperature': temperature,
                        'humidity': humidity,
                        'resent': True # Add a flag indicating this is a resend
                    })
                    
                    try:
                        # Ensure MQ connection is alive
                        if not mq_conn or mq_conn.is_closed:
                            logging.warning("RabbitMQ connection lost during resend. Reconnecting...")
                            mq_conn, mq_channel = connect_rabbitmq()
                        
                        mq_channel.basic_publish(
                            exchange='',
                            routing_key=RABBITMQ_QUEUE,
                            body=message_body,
                            properties=pika.BasicProperties(delivery_mode=2))
                        
                        # Mark as sent using the thread-specific connection
                        cursor_update = db_conn_resend.cursor()
                        cursor_update.execute("UPDATE sensor_data SET sent_to_mq = 1 WHERE id = ?", (record_id,))
                        db_conn_resend.commit()
                        cursor_update.close()
                        RESENT_MESSAGES_TOTAL.labels(device_id=DEVICE_ID).inc()
                        logging.info(f"Successfully resent message for record ID: {record_id}")
                        
                    except pika.exceptions.AMQPConnectionError as e_mq:
                        logging.error(f"RabbitMQ connection error during resend for record ID {record_id}: {e_mq}. Will retry later.")
                        RESEND_FAILURES_TOTAL.labels(device_id=DEVICE_ID).inc()
                        # Ensure connection is closed before next reconnect attempt
                        if mq_conn and not mq_conn.is_closed: mq_conn.close()
                        break # Stop trying for now if connection fails
                    except Exception as e_resend:
                        logging.error(f"Unexpected error during resend for record ID {record_id}: {e_resend}")
                        RESEND_FAILURES_TOTAL.labels(device_id=DEVICE_ID).inc()
                        # Decide if we should break or continue with next record
                        
        except sqlite3.Error as e_sql:
            logging.error(f"SQLite error during resend check: {e_sql}")
            # Close the connection if a SQLite error occurs, it might be invalid
            if db_conn_resend is not None:
                db_conn_resend.close()
                db_conn_resend = None 
        except Exception as e_check:
            logging.error(f"Unexpected error during resend check loop: {e_check}")
            # Consider closing DB connection here too?
            # if db_conn_resend is not None:
            #     db_conn_resend.close()
            #     db_conn_resend = None 

def main():
    logging.info(f"Edge App Started - Device ID: {DEVICE_ID}")
    
    # Start Prometheus metrics server
    try:
        start_http_server(METRICS_PORT)
        logging.info(f"Started Prometheus metrics server on port {METRICS_PORT}")
    except Exception as e:
        logging.error(f"Failed to start Prometheus metrics server on port {METRICS_PORT}: {e}")
        # Decide if this is fatal. For now, continue without metrics server.

    # Main thread's DB connection (only used by main loop)
    db_conn_main = connect_sqlite()
    init_db(db_conn_main)
    
    # Need global access for reconnects in resend thread
    global mq_conn, mq_channel
    mq_conn, mq_channel = connect_rabbitmq()

    # Start the background resend thread (no longer passes db_conn)
    resend_thread = threading.Thread(target=resend_unsent_messages, daemon=True)
    resend_thread.start()

    count = 0
    # --- Network Outage Simulation State ---
    network_available = True
    network_state_change_time = time.time()
    outage_start_time = None # Track start for duration
    buffered_count_during_outage = 0 # Track buffered count
    need_to_send_status = False # Flag to send status on reconnect
    # -------------------------------------
    while True:
        try:
            # --- Network Outage Simulation Logic ---
            if SIMULATE_NETWORK_OUTAGE_ENABLED:
                current_time = time.time()
                if network_available:
                    if current_time - network_state_change_time >= SIMULATE_ONLINE_DURATION_SECONDS:
                        logging.warning(f"SIMULATING NETWORK OUTAGE STARTING (Duration: {SIMULATE_OUTAGE_DURATION_SECONDS}s)")
                        network_available = False
                        network_state_change_time = current_time
                        outage_start_time = current_time # Record outage start time
                        buffered_count_during_outage = 0 # Reset counter for this outage
                        # Close existing MQ connection if open to simulate outage immediately
                        if mq_conn and not mq_conn.is_closed:
                            try:
                                mq_conn.close()
                                logging.info("Closed MQ connection for simulated outage.")
                            except Exception as close_e:
                                logging.warning(f"Error closing MQ connection during simulated outage: {close_e}")
                        mq_conn = None # Ensure it's marked as closed
                        mq_channel = None
                else: # Network is down
                    # Increment outage duration counter (approximately, by sleep interval)
                    # Consider getting a more precise duration if needed
                    NETWORK_OUTAGE_SECONDS_TOTAL.labels(device_id=DEVICE_ID).inc(1) # Assuming 1s sleep

                    if current_time - network_state_change_time >= SIMULATE_OUTAGE_DURATION_SECONDS:
                        logging.warning("SIMULATING NETWORK OUTAGE ENDED")
                        network_available = True
                        network_state_change_time = current_time
                        # Set flag to send status message on next successful connect/publish
                        if outage_start_time:
                            need_to_send_status = True 
                            outage_start_time = None # Reset for next cycle
                        # Will attempt reconnect on next publish cycle
            # -------------------------------------

            # 1. Simulate generating sensor data
            temperature = 20 + (count % 5) # Simulate some variation
            humidity = 60 + (count % 10)
            timestamp = time.strftime('%Y-%m-%d %H:%M:%S')
            
            # 2. Insert data into local SQLite DB (with timing)
            cursor = db_conn_main.cursor()
            start_time = time.time()
            cursor.execute(
                "INSERT INTO sensor_data (device_id, timestamp, temperature, humidity, sent_to_mq) VALUES (?, ?, ?, ?, 0)", # Default sent_to_mq to 0
                (DEVICE_ID, timestamp, temperature, humidity)
            )
            db_conn_main.commit()
            record_id = cursor.lastrowid
            duration = time.time() - start_time
            SQLITE_INSERT_DURATION.labels(device_id=DEVICE_ID).observe(duration)
            SQLITE_INSERTS_TOTAL.labels(device_id=DEVICE_ID).inc()
            logging.info(f"Inserted data (ID: {record_id}) into SQLite: Temp={temperature}, Hum={humidity} (took {duration:.4f}s)")

            # 3. Prepare message for RabbitMQ
            message_body = json.dumps({
                'record_id': record_id,
                'device_id': DEVICE_ID,
                'timestamp': timestamp,
                'temperature': temperature,
                'humidity': humidity
            })

            # >>> START SIMULATION <<<
            # Simulate Latency
            if SIMULATE_LATENCY_MS > 0:
                latency_sec = SIMULATE_LATENCY_MS / 1000.0
                logging.info(f"Simulating {latency_sec:.3f}s network latency before publish...")
                time.sleep(latency_sec)

            # Simulate Packet Loss
            if SIMULATE_PACKET_LOSS_PERCENT > 0 and random.uniform(0, 100) < SIMULATE_PACKET_LOSS_PERCENT:
                logging.warning(f"Simulating packet loss - Skipping publish for record ID: {record_id}")
                # DO NOT mark as sent here, the resend mechanism will pick it up later
                count += 1
                time.sleep(10) # Still wait for next cycle
                continue # Skip the actual publish
            # >>> END SIMULATION <<<

            # >>> START NETWORK OUTAGE CHECK <<<
            if SIMULATE_NETWORK_OUTAGE_ENABLED and not network_available:
                logging.warning(f"Network unavailable - Skipping publish for record ID: {record_id}")
                # Increment buffered count metric AND state variable
                RECORDS_BUFFERED_DURING_OUTAGE_TOTAL.labels(device_id=DEVICE_ID).inc()
                buffered_count_during_outage += 1
                # DO NOT mark as sent, DO NOT attempt publish
                count += 1
                # Use the main loop sleep interval
                # time.sleep(1) # Or whatever interval is set below
            else:
                # Only publish if network is available
                # 4. Publish message to RabbitMQ (with timing)
                if not mq_conn or mq_conn.is_closed:
                    logging.warning("RabbitMQ connection lost or not established. Reconnecting...")
                    mq_conn, mq_channel = connect_rabbitmq()
                    # Note: If connection succeeds here after an outage, the status flag is still set

                # --- Send Status Message If Needed ---
                if need_to_send_status:
                    logging.info("Attempting to send reconnection status message...")
                    status_message = {
                        'type': 'status',
                        'device_id': DEVICE_ID,
                        'status': 'reconnected',
                        'timestamp': time.strftime('%Y-%m-%d %H:%M:%S'),
                        'last_outage_duration_seconds': SIMULATE_OUTAGE_DURATION_SECONDS, # Use configured duration
                        'buffered_records_during_outage': buffered_count_during_outage
                    }
                    try:
                        mq_channel.basic_publish(
                            exchange='',
                            routing_key=RABBITMQ_QUEUE,
                            body=json.dumps(status_message),
                            properties=pika.BasicProperties(delivery_mode=2)
                        )
                        logging.info(f"Successfully sent reconnection status: {status_message}")
                        # Reset counters and flag AFTER successful send
                        NETWORK_OUTAGE_SECONDS_TOTAL.clear() # Or just reset if keeping total history
                        RECORDS_BUFFERED_DURING_OUTAGE_TOTAL.clear()
                        need_to_send_status = False
                        buffered_count_during_outage = 0 # Reset state variable
                    except Exception as status_e:
                        logging.error(f"Failed to send status message: {status_e}. Will retry on next publish.")
                        # Keep flag True to retry
                # -------------------------------------

                # --- Publish Regular Data Message (if status sent or not needed) ---
                if not need_to_send_status:
                    start_time = time.time()
                    mq_channel.basic_publish(
                        exchange='',
                        routing_key=RABBITMQ_QUEUE,
                        body=message_body,
                        properties=pika.BasicProperties(
                            delivery_mode=2,  # make message persistent
                        ))
                    duration = time.time() - start_time
                    MQ_PUBLISH_DURATION.labels(device_id=DEVICE_ID).observe(duration)
                    MQ_PUBLISH_TOTAL.labels(device_id=DEVICE_ID).inc()
                    logging.info(f"Published message to RabbitMQ: {message_body} (took {duration:.4f}s)")
                    
                    # 5. Mark as sent ONLY after successful publish using main connection
                    cursor_update = db_conn_main.cursor()
                    cursor_update.execute("UPDATE sensor_data SET sent_to_mq = 1 WHERE id = ?", (record_id,))
                    db_conn_main.commit()
                    cursor_update.close()
            # >>> END NETWORK OUTAGE CHECK <<<

            count += 1
            time.sleep(1) # Performance Test: Increased frequency

        except pika.exceptions.AMQPConnectionError as e:
            logging.error(f"RabbitMQ connection error during publish: {e}. Attempting reconnect...")
            MQ_PUBLISH_FAILURES_TOTAL.labels(device_id=DEVICE_ID).inc() # Increment failure counter
            # Ensure connection is closed before reconnecting
            if mq_conn and not mq_conn.is_closed: mq_conn.close()
            mq_conn, mq_channel = connect_rabbitmq()
            # Don't increment count or sleep here, retry immediately after reconnect
            
        except sqlite3.Error as e:
            logging.error(f"SQLite error in main loop: {e}")
            # Consider how to handle main loop DB errors (e.g., retry connection?)
            time.sleep(5)

        except Exception as e:
            logging.error(f"An unexpected error occurred: {e}")
            time.sleep(5)

# Need mq_conn and mq_channel globally for resend thread access
mq_conn = None
mq_channel = None

if __name__ == '__main__':
    main() 