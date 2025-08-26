import time
import os
import re
import pika
import json
import psycopg2
import logging
from psycopg2.extras import execute_values
from prometheus_client import start_http_server, Counter, Histogram # Import Prometheus

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

# Configuration
METRICS_PORT = int(os.getenv("METRICS_PORT", 8000))
RABBITMQ_HOST = os.getenv("RABBITMQ_SERVICE_HOST", "rabbitmq-service")
RABBITMQ_PORT = int(os.getenv("RABBITMQ_SERVICE_PORT_AMQP", 5672))
RABBITMQ_QUEUE = 'edge_to_central'
TIMESCALEDB_HOST = os.getenv("TIMESCALEDB_SERVICE_HOST", "timescaledb-service")
TIMESCALEDB_USER = os.getenv("POSTGRES_USER", "postgres")
TIMESCALEDB_PASSWORD = os.getenv("POSTGRES_PASSWORD", "password")
TIMESCALEDB_DB = os.getenv("POSTGRES_DB", "postgres")

# Prometheus Metrics Definitions
MQ_RECEIVED_TOTAL = Counter('central_mq_received_total', 'Total number of messages received from RabbitMQ')
TIMESCALEDB_INSERTS_TOTAL = Counter('central_timescaledb_inserts_total', 'Total number of records inserted into TimescaleDB')
MESSAGE_PROCESSING_DURATION = Histogram('central_message_processing_duration_seconds', 'Histogram of message processing duration (MQ receive to DB insert)')
TIMESCALEDB_INSERT_FAILURES_TOTAL = Counter('central_timescaledb_insert_failures_total', 'Total number of failed TimescaleDB inserts')
MQ_NACKED_MESSAGES_TOTAL = Counter('central_mq_nacked_messages_total', 'Total number of messages NACKed')
JSON_DECODE_FAILURES_TOTAL = Counter('central_json_decode_failures_total', 'Total number of failed JSON decodes')
UNEXPECTED_PROCESSING_ERRORS_TOTAL = Counter('central_unexpected_processing_errors_total', 'Total number of unexpected errors during message processing')
POTENTIAL_DUPLICATE_MESSAGES_TOTAL = Counter('central_potential_duplicate_messages_total', 'Total number of potentially duplicate messages received (based on edge_record_id)')
RESENT_MESSAGES_RECEIVED_TOTAL = Counter('central_resent_messages_received_total', 'Total number of messages received that were marked as resent by edge')

def get_timescaledb_port():
    timescaledb_port_env = os.getenv("TIMESCALEDB_SERVICE_PORT", "5432")
    try:
        return int(timescaledb_port_env)
    except ValueError:
        match = re.search(r':(\d+)$', timescaledb_port_env)
        if match:
            port = int(match.group(1))
            logging.info(f"Extracted TimescaleDB port {port} from {timescaledb_port_env}")
            return port
        else:
            logging.warning(f"Could not parse TIMESCALEDB_SERVICE_PORT ('{timescaledb_port_env}'). Using default 5432.")
            return 5432

TIMESCALEDB_PORT = get_timescaledb_port()

def connect_timescaledb():
    while True:
        try:
            logging.info(f"Connecting to TimescaleDB at {TIMESCALEDB_HOST}:{TIMESCALEDB_PORT} as user {TIMESCALEDB_USER}...")
            conn = psycopg2.connect(
                dbname=TIMESCALEDB_DB,
                user=TIMESCALEDB_USER,
                password=TIMESCALEDB_PASSWORD,
                host=TIMESCALEDB_HOST,
                port=TIMESCALEDB_PORT
            )
            logging.info("TimescaleDB connected.")
            return conn
        except psycopg2.OperationalError as e:
            logging.error(f"TimescaleDB connection failed: {e}. Retrying in 5 seconds...")
            time.sleep(5)

def init_db(conn):
    try:
        with conn.cursor() as cursor:
            logging.info("Initializing TimescaleDB table 'edge_sensor_data'...")
            cursor.execute("CREATE EXTENSION IF NOT EXISTS timescaledb;")
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS edge_sensor_data (
                    time TIMESTAMPTZ NOT NULL,
                    device_id TEXT NOT NULL,
                    temperature DOUBLE PRECISION,
                    humidity DOUBLE PRECISION,
                    edge_record_id INTEGER
                );
            """)
            # Remove the unique constraint logic
            # Check if hypertable
            cursor.execute("""
                SELECT 1 FROM timescaledb_information.hypertables 
                WHERE hypertable_schema = 'public' AND hypertable_name = 'edge_sensor_data';
            """)
            is_hypertable = cursor.fetchone()
            if not is_hypertable:
                logging.info("Creating hypertable...")
                cursor.execute("SELECT create_hypertable('edge_sensor_data', by_range('time'));")
            else:
                logging.info("'edge_sensor_data' is already a hypertable.")
        conn.commit()
        logging.info("TimescaleDB table 'edge_sensor_data' initialized.")
    except (Exception, psycopg2.Error) as error:
        logging.error(f"Error initializing TimescaleDB: {error}")
        conn.rollback() # Roll back the transaction on error
        raise

def mq_callback(ch, method, properties, body):
    global db_conn
    start_time = time.time()
    MQ_RECEIVED_TOTAL.inc()
    message = None # Define message outside try block for logging
    device_id = "unknown" # Default device ID
    try:
        message = json.loads(body.decode('utf-8'))
        device_id = message.get('device_id', device_id) # Get device ID early

        # --- Check if it's a status message ---
        if message.get('type') == 'status':
            logging.info(f"Received status message from {device_id}: {message}")
            # ACK the status message, no further processing needed for it
            ch.basic_ack(delivery_tag=method.delivery_tag)
            return # Exit callback early for status messages
        # -------------------------------------

        # --- Process regular sensor data message ---
        record_id = message.get('record_id')
        log_prefix = f"Message {record_id} from {device_id}:"
        logging.info(f"{log_prefix} Received")
        
        if message.get('resent'):
            logging.warning(f"{log_prefix} Message was marked as resent.")
            RESENT_MESSAGES_RECEIVED_TOTAL.inc()

        data_to_insert = (
            message.get('timestamp'), 
            device_id,
            message.get('temperature'),
            message.get('humidity'),
            record_id
        )
        
        if db_conn is None or db_conn.closed != 0:
            logging.warning("TimescaleDB connection lost. Reconnecting...")
            db_conn = connect_timescaledb()

        # Check if record already exists
        record_exists = False
        with db_conn.cursor() as cursor_check:
            cursor_check.execute(
                "SELECT 1 FROM edge_sensor_data WHERE device_id = %s AND edge_record_id = %s LIMIT 1",
                (device_id, record_id)
            )
            record_exists = cursor_check.fetchone() is not None
        
        if record_exists:
            POTENTIAL_DUPLICATE_MESSAGES_TOTAL.inc()
            logging.warning(f"{log_prefix} Record already exists (potential duplicate), skipping insert.")
            inserted_count = 0 # Indicate skipped insert
        else:
            # Insert data if it doesn't exist
            with db_conn.cursor() as cursor_insert:
                sql = """
                    INSERT INTO edge_sensor_data (time, device_id, temperature, humidity, edge_record_id)
                    VALUES (%s, %s, %s, %s, %s);
                """
                cursor_insert.execute(sql, data_to_insert)
                inserted_count = cursor_insert.rowcount # Should be 1
            db_conn.commit()
            TIMESCALEDB_INSERTS_TOTAL.inc()
            logging.info(f"{log_prefix} Inserted data into TimescaleDB.")

        # ACK regardless of whether it was a duplicate or not (we processed it)
        ch.basic_ack(delivery_tag=method.delivery_tag)
        duration = time.time() - start_time
        logging.info(f"{log_prefix} Successfully processed and ACKed (Skipped Insert: {inserted_count == 0}) (took {duration:.4f}s)")

    except json.JSONDecodeError as e:
        logging.error(f"Failed to decode JSON message: {body}. Error: {e}")
        JSON_DECODE_FAILURES_TOTAL.inc()
        ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False) # Don't requeue bad messages
        MQ_NACKED_MESSAGES_TOTAL.inc()
    except psycopg2.Error as e:
        # Log which record failed if message was decoded
        record_info = f"for record {message.get('record_id')}" if message else ""
        logging.error(f"TimescaleDB error {record_info}: {e}")
        TIMESCALEDB_INSERT_FAILURES_TOTAL.inc()
        try: 
            if db_conn and db_conn.closed == 0: db_conn.rollback()
        except Exception as rb_e:
            logging.error(f"Error rolling back transaction: {rb_e}")
        # Requeue the message to retry after DB issue potentially resolves
        ch.basic_nack(delivery_tag=method.delivery_tag, requeue=True)
        MQ_NACKED_MESSAGES_TOTAL.inc()
        time.sleep(5)
        if db_conn is None or db_conn.closed != 0:
             db_conn = connect_timescaledb()
    except Exception as e:
        record_info = f"for record {message.get('record_id')}" if message else ""
        logging.error(f"Unexpected error processing message {record_info}: {e}")
        UNEXPECTED_PROCESSING_ERRORS_TOTAL.inc()
        ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False) 
        MQ_NACKED_MESSAGES_TOTAL.inc()

def start_consuming(db_connection):
    global db_conn
    db_conn = db_connection # Store connection globally for callback
    while True:
        try:
            logging.info(f"Connecting to RabbitMQ at {RABBITMQ_HOST}:{RABBITMQ_PORT} for consumption...")
            connection = pika.BlockingConnection(pika.ConnectionParameters(host=RABBITMQ_HOST, port=RABBITMQ_PORT))
            channel = connection.channel()
            channel.queue_declare(queue=RABBITMQ_QUEUE, durable=True)
            channel.basic_qos(prefetch_count=1) # Process one message at a time
            channel.basic_consume(queue=RABBITMQ_QUEUE, on_message_callback=mq_callback)
            
            logging.info("Waiting for messages. To exit press CTRL+C")
            channel.start_consuming()
        except pika.exceptions.AMQPConnectionError as e:
            logging.error(f"RabbitMQ connection failed during consumption: {e}. Retrying in 5 seconds...")
            # Ensure connection is closed if partially open
            try: 
                if connection and not connection.is_closed: connection.close()
            except NameError:
                pass # connection variable might not be assigned
            time.sleep(5)
        except KeyboardInterrupt:
            logging.info("CTRL+C pressed. Stopping consumption...")
            if channel and channel.is_open: channel.stop_consuming()
            if connection and connection.is_open: connection.close()
            break
        except Exception as e:
             logging.error(f"Unexpected error in consumption loop: {e}. Retrying in 5 seconds...")
             time.sleep(5)

def main():
    logging.info("Central App Started")
    
    # Start Prometheus metrics server
    try:
        start_http_server(METRICS_PORT)
        logging.info(f"Started Prometheus metrics server on port {METRICS_PORT}")
    except Exception as e:
        logging.error(f"Failed to start Prometheus metrics server on port {METRICS_PORT}: {e}")

    db_conn_main = connect_timescaledb()
    init_db(db_conn_main)
    start_consuming(db_conn_main)
    if db_conn_main and db_conn_main.closed == 0:
        db_conn_main.close()
        logging.info("TimescaleDB connection closed.")
    logging.info("Central App Exiting.")

# Global variable for DB connection accessible by callback
db_conn = None

if __name__ == '__main__':
    main() 