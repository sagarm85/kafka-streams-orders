import uuid
import json
import random
import time
import socket
import sys

from datetime import datetime, timedelta
from confluent_kafka import Producer
from aws_msk_iam_sasl_signer import MSKAuthTokenProvider
from collections import deque

# --- Configuration ---
BOOTSTRAP_SERVERS = "localhost:9092"#'b-2.mskaggregation.j79sb7.c2.kafka.ap-southeast-1.amazonaws.com:9098,b-1.mskaggregation.j79sb7.c2.kafka.ap-southeast-1.amazonaws.com:9098,b-3.mskaggregation.j79sb7.c2.kafka.ap-southeast-1.amazonaws.com:9098' # Confluent Kafka expects a string
ORDER_TOPIC = 'orders'
PAYMENT_TOPIC = 'payments' # Using 'payments-topic' as per your config
PRODUCT_TOPIC = 'products'
CUSTOMER_TOPIC = 'customers'

NUM_CUSTOMERS = 100
NUM_PRODUCTS = 1000

# Throughput for transactional data (orders, payments)
# This rate applies to ORDERS produced per second. Payments will be produced opportunistically.
RECORDS_PER_SECOND_FOR_ORDERS = 30
SIMULATION_DURATION_HOURS = 0.05 # 12 mins

# Calculate total records and sleep interval for order production
TOTAL_SIMULATION_SECONDS = SIMULATION_DURATION_HOURS * 3600
SLEEP_INTERVAL = 1.0 / RECORDS_PER_SECOND_FOR_ORDERS


# Payload size for transaction messages (orders, payments)
TARGET_PAYLOAD_SIZE_KB = 50
PAYLOAD_FILL_CHAR = 'x'

# Payment delay configuration (real-world delay between order and payment production)
MIN_PAYMENT_DELAY_SECONDS = 5
MAX_PAYMENT_DELAY_SECONDS = 60 # Up to 1 minute delay

# --- Global Lists to Store Master IDs ---
customer_ids = []
product_ids = []

# --- Helper Functions ---

def oauth_cb(oauth_config):
    auth_token, expiry_ms = MSKAuthTokenProvider.generate_auth_token("ap-southeast-1", aws_debug_creds = True)
    # Note that this library expects oauth_cb to return expiry time in seconds since epoch, while the token generator
    # returns expiry in ms
    return auth_token, expiry_ms / 1000

def generate_large_string(target_bytes):
    """Generates a string of approximately the target byte size."""
    # Subtract some bytes for JSON overhead (keys, braces, quotes, commas, numbers)
    # This is an estimate; actual size will vary slightly
    base_string_length = target_bytes - 2048 # Adjust this based on your JSON structure overhead
    if base_string_length < 0:
        base_string_length = 0
    return PAYLOAD_FILL_CHAR * base_string_length

# Large text content to be embedded in payloads (only for order/payment to meet 50KB)
LARGE_TEXT_CONTENT = generate_large_string(TARGET_PAYLOAD_SIZE_KB * 1024)

def delivery_report(err, msg):
    """Callback function for Kafka message delivery."""
    if err is not None:
        sys.stderr.write(f'Message delivery failed: {err}\n')
    # else:
    #     sys.stdout.write(f'Message delivered to {msg.topic()} [{msg.partition()}] @ {msg.offset()}\n')

# --- Payload Generation Functions ---

def generate_customer_payload(customer_id, ts):
    # Customer payload can be smaller as it's master data
    payload = {
        "customerId": customer_id,
        "name": f"Customer {customer_id.split('-')[-1]}",
        "email": f"user.{customer_id.split('-')[-1]}@example.com",
        "address": f"{random.randint(1, 999)} Master St, {random.choice(['CityA', 'CityB'])}, StateX, {random.randint(10000, 99999)}",
        "registrationDate": (ts - timedelta(days=random.randint(1, 1000))).isoformat() + "Z",
        "type": random.choice(["Individual", "Business"]),
        "status": random.choice(["Active", "Inactive"]),
        "details": "This is some standard customer detail text."
    }
    return customer_id, json.dumps(payload)

def generate_product_payload(product_id, ts):
    # Product payload can be smaller as it's master data
    payload = {
        "productId": product_id,
        "productName": f"Product {product_id.split('-')[-1]} {random.choice(['Laptop', 'Smartphone', 'Headphones', 'Monitor', 'Webcam', 'Mouse', 'Keyboard', 'Printer', 'Speaker', 'Router'])}",
        "category": random.choice(["Electronics", "Accessories", "Peripherals", "Networking"]),
        "price": round(random.uniform(20.0, 5000.0), 2),
        "sku": f"SKU-{product_id.split('-')[-1]}",
        "weight_kg": round(random.uniform(0.1, 10.0), 2),
        "dimensions_cm": {"length": random.randint(10, 100), "width": random.randint(5, 50), "height": random.randint(1, 30)},
        "releaseDate": (ts - timedelta(days=random.randint(1, 500))).isoformat() + "Z",
        "description": "This is a detailed description of the product, including its features and benefits."
    }
    return product_id, json.dumps(payload)

def generate_order_payload(order_num, ts, selected_customer_id, selected_product_id):
    order_id = f"ORDER_{order_num}" # Sequential order ID
    payload = {
        "orderId": order_id,
        "customerId": selected_customer_id,
        "productId": selected_product_id,
        "amount": round(random.uniform(10.0, 10000.0), 2),
        "currency": random.choice(["USD", "EUR", "GBP", "JPY"]),
        "orderDate": ts.isoformat() + "Z",
        "status": random.choice(["PENDING", "PROCESSING", "COMPLETED", "CANCELLED"]),
        "shippingAddress": {
            "street": f"{random.randint(1, 999)} Transaction St",
            "city": random.choice(["New York", "Los Angeles", "Chicago", "Houston", "Phoenix"]),
            "state": random.choice(["NY", "CA", "IL", "TX", "AZ"]),
            "zipCode": f"{random.randint(10000, 99999)}",
            "country": "USA"
        },
        "items": [
            {"itemId": f"ITEM-{uuid.uuid4().hex[:4]}", "productId": selected_product_id, "quantity": random.randint(1, 5), "unitPrice": round(random.uniform(5.0, 500.0), 2)}
        ],
        "notes": LARGE_TEXT_CONTENT # Fill the rest of the payload size
    }
    return order_id, json.dumps(payload) # Use order_id as Kafka key

def generate_payment_payload(payment_num, order_id_for_link, ts, selected_customer_id):
    payment_id = f"PAY_{payment_num}" # Sequential payment ID
    payload = {
        "paymentId": payment_id,
        "orderId": order_id_for_link, # Link to the order
        "customerId": selected_customer_id, # Can be included for customer join if needed
        "amount": round(random.uniform(10.0, 10000.0), 2),
        "currency": random.choice(["USD", "EUR", "GBP", "JPY"]),
        "paymentDate": ts.isoformat() + "Z",
        "method": random.choice(["CreditCard", "DebitCard", "PayPal", "BankTransfer"]),
        "status": random.choice(["COMPLETED", "FAILED", "PENDING", "REFUNDED"]),
        "transactionDetails": {
            "bank": random.choice(["BankA", "BankB", "BankC"]),
            "cardType": random.choice(["Visa", "MasterCard", "Amex"]),
            "last4Digits": f"{random.randint(1000, 9999)}",
            "authCode": f"AUTH-{uuid.uuid4().hex[:6]}"
        },
        "metadata": LARGE_TEXT_CONTENT # Fill the rest of the payload size
    }
    # Important: The Kafka key for payment should still be the order_id for the join.
    # The 'paymentId' in the payload is a field, not necessarily the Kafka key.
    return order_id_for_link, json.dumps(payload)

# --- Master Data Generation ---
def generate_master_data(producer):
    global customer_ids, product_ids
    print("\n--- Generating Master Data ---")
    current_ts = datetime.utcnow()

    # Generate Customers
    print(f"Generating {NUM_CUSTOMERS} customer records...")
    for i in range(NUM_CUSTOMERS):
        # customer_id = f"CUST-{uuid.uuid4().hex[:8]}" # UUID for master data to ensure uniqueness for KTable keys
        customer_id = f"CUST-{i:05d}"
        customer_ids.append(customer_id)
        key, value = generate_customer_payload(customer_id, current_ts)
        producer.produce(CUSTOMER_TOPIC, key=key.encode('utf-8'), value=value.encode('utf-8'), callback=delivery_report)
        producer.poll(0)
        if (i + 1) % 10 == 0:
            sys.stdout.write(f"\rCustomers: {i + 1}/{NUM_CUSTOMERS}")
            sys.stdout.flush()
    print("\nCustomer data generation complete. Flushing...")
    producer.flush(timeout=10)

    # Generate Products
    print(f"Generating {NUM_PRODUCTS} product records...")
    for i in range(NUM_PRODUCTS):
        # product_id = f"PROD-{uuid.uuid4().hex[:8]}" # UUID for master data to ensure uniqueness for KTable keys
        product_id = f"PROD-{i:05d}"
        product_ids.append(product_id)
        key, value = generate_product_payload(product_id, current_ts)
        producer.produce(PRODUCT_TOPIC, key=key.encode('utf-8'), value=value.encode('utf-8'), callback=delivery_report)
        producer.poll(0)
        if (i + 1) % 100 == 0:
            sys.stdout.write(f"\rProducts: {i + 1}/{NUM_PRODUCTS}")
            sys.stdout.flush()
    print("\nProduct data generation complete. Flushing...")
    producer.flush(timeout=10)

    print("Master data generation finished.\n")


# --- Main Simulation ---
if __name__ == "__main__":
    producer_conf = {
        'bootstrap.servers': BOOTSTRAP_SERVERS,
        # "client.id": socket.gethostname(),
        # "security.protocol": "SASL_SSL",
        # "sasl.mechanisms": "OAUTHBEARER",
        # "oauth_cb": oauth_cb,
        "queue.buffering.max.messages": 10000000,
        'acks': '1', # Acks=1 for good balance of durability and performance
        'retries': 3,
        'linger.ms': 5 # Group messages to reduce network overhead
        # 'acks': 'all' # Ensure all replicas acknowledge the message. Use '1' for higher throughput.
        # 'linger.ms': 10 # Batch messages for a short period to increase throughput
    }

    producer = Producer(producer_conf)

    # 1. Generate Master Data
    generate_master_data(producer)

    if not customer_ids or not product_ids:
        print("Error: Master data not generated successfully. Exiting.")
        sys.exit(1)

    # 2. Start Transactional Data Simulation
    print(f"Starting transactional data simulation for {SIMULATION_DURATION_HOURS} hours...")
    print(f"Targeting {RECORDS_PER_SECOND_FOR_ORDERS} orders/second.")
    print(f"Payment production will be delayed by {MIN_PAYMENT_DELAY_SECONDS}-{MAX_PAYMENT_DELAY_SECONDS} seconds.")
    print(f"Transaction payload size: ~{TARGET_PAYLOAD_SIZE_KB}KB per message.")

    start_real_time = time.time()
    num_orders_sent = 0
    num_payments_sent_actual = 0 # Count of payments actually produced
    num_payments_scheduled = 0 # Count of payments added to the pending queue

    # Queue to hold payments scheduled for future production
    # Stores: (scheduled_real_time, order_id_link, customer_id_link, payment_sequential_num, order_event_timestamp)
    # The order_event_timestamp is carried along to set paymentDate realistically.
    pending_payments = deque()

    # Loop to control order production rate
    for i in range(int(TOTAL_SIMULATION_SECONDS * RECORDS_PER_SECOND_FOR_ORDERS)):
        current_sim_event_time = datetime.utcnow() # Represents the logical "event time" for new order
        current_real_time_for_scheduling = time.time() # Represents the actual wall-clock time for scheduling production

        # 1. Generate and produce Order message
        selected_customer_id = random.choice(customer_ids)
        selected_product_id = random.choice(product_ids)

        order_kafka_key, order_json_value = generate_order_payload(
            num_orders_sent, current_sim_event_time, selected_customer_id, selected_product_id
        )
        producer.produce(ORDER_TOPIC, key=order_kafka_key.encode('utf-8'), value=order_json_value.encode('utf-8'), callback=delivery_report)
        # 4. Poll for delivered messages and errors
        producer.poll(0)

        num_orders_sent += 1

        # 2. Schedule Payment for delayed production
        delay_seconds = random.uniform(MIN_PAYMENT_DELAY_SECONDS, MAX_PAYMENT_DELAY_SECONDS)
        scheduled_payment_real_time = current_real_time_for_scheduling + delay_seconds
        num_payments_scheduled += 1
        # Store payment details needed for production, including the order's event timestamp
        pending_payments.append((
            scheduled_payment_real_time,
            order_kafka_key,
            selected_customer_id,
            num_payments_scheduled,
            current_sim_event_time # The timestamp from when the order happened
        ))

        # 3. Process any pending payments that are now due
        # Process from left of deque (oldest scheduled first)
        while pending_payments and pending_payments[0][0] <= time.time():
            scheduled_time, order_id_link, customer_id_link, payment_num, order_event_ts = pending_payments.popleft()

            # The payment's event timestamp should be after the order's event timestamp
            payment_event_ts = order_event_ts + timedelta(seconds=random.uniform(0.1, delay_seconds)) # Ensure payment is logically after order

            payment_kafka_key, payment_json_value = generate_payment_payload(
                payment_num, order_id_link, payment_event_ts, customer_id_link
            )
            producer.produce(PAYMENT_TOPIC, key=payment_kafka_key.encode('utf-8'), value=payment_json_value.encode('utf-8'), callback=delivery_report)
            num_payments_sent_actual += 1


        # 4. Poll for delivered messages and errors
        producer.poll(0)

        # 5. Rate limiting for order production
        elapsed_real_time = time.time() - start_real_time
        expected_elapsed_time_for_orders = (i + 1) * SLEEP_INTERVAL
        sleep_needed = expected_elapsed_time_for_orders - elapsed_real_time
        if sleep_needed > 0:
            time.sleep(sleep_needed)

        # 6. Print progress and flush periodically
        if (i + 1) % RECORDS_PER_SECOND_FOR_ORDERS == 0:
            current_rate_orders = num_orders_sent / (elapsed_real_time if elapsed_real_time > 0 else 1)
            current_rate_payments = num_payments_sent_actual / (elapsed_real_time if elapsed_real_time > 0 else 1)

            print(f"Produced {num_orders_sent} orders, {num_payments_sent_actual} payments (Scheduled: {num_payments_scheduled}). "
                  f"Pending payments: {len(pending_payments)}. Elapsed: {int(elapsed_real_time)}s. "
                  f"Order Rate: {current_rate_orders:.2f} rec/sec, Payment Rate: {current_rate_payments:.2f} rec/sec")
            producer.flush(timeout=5)

        producer.poll(0)

    # Final phase: Process any remaining scheduled payments after the main order generation loop ends
    print("\nSimulation complete. Processing remaining pending payments...")
    while pending_payments:
        # Check if the next payment is due
        if pending_payments[0][0] > time.time():
            time_to_wait = pending_payments[0][0] - time.time()
            if time_to_wait > 0:
                print(f"Waiting {time_to_wait:.2f}s for next payment to be due... (Queue size: {len(pending_payments)})")
                time.sleep(time_to_wait) # Wait for the next payment to become due

        # Produce all payments that are now due
        while pending_payments and pending_payments[0][0] <= time.time():
            scheduled_time, order_id_link, customer_id_link, payment_num, order_event_ts = pending_payments.popleft()

            payment_event_ts = order_event_ts + timedelta(seconds=random.uniform(0.1, MAX_PAYMENT_DELAY_SECONDS)) # Use max delay for timestamp if order time is in past
            if payment_event_ts > datetime.utcnow(): # Ensure payment event timestamp doesn't go into future (for old orders)
                payment_event_ts = datetime.utcnow()

            payment_kafka_key, payment_json_value = generate_payment_payload(
                payment_num, order_id_link, payment_event_ts, customer_id_link
            )
            producer.produce(PAYMENT_TOPIC, key=payment_kafka_key.encode('utf-8'), value=payment_json_value.encode('utf-8'), callback=delivery_report)
            num_payments_sent_actual += 1

        producer.poll(0)
        producer.flush(timeout=5) # Flush periodically during final processing

    end_real_time = time.time()
    total_duration = end_real_time - start_real_time

    print(f"\n--- Simulation Summary ---")
    print(f"Total duration: {total_duration:.2f} seconds ({total_duration/3600:.2f} hours)")
    print(f"Total customers generated: {NUM_CUSTOMERS}")
    print(f"Total products generated: {NUM_PRODUCTS}")
    print(f"Total orders sent: {num_orders_sent}")
    print(f"Total payments sent: {num_payments_sent_actual}") # This now accurately reflects produced payments
    print(f"Effective order rate: {num_orders_sent / total_duration:.2f} records/sec")
    print(f"Effective payment rate: {num_payments_sent_actual / total_duration:.2f} records/sec")
    print(f"Target transaction payload size: ~{TARGET_PAYLOAD_SIZE_KB}KB")
    exit(0)
