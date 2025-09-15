from kafka import KafkaConsumer, KafkaProducer
import logging
import time
import json
from typing import Callable

"""
Expects as input a dict (json) and return a boolean when process is successful
"""
ConsumerCallback = Callable[[dict], bool]


class Setup:
    bootstrap_servers: list[str]
    consumer_group_id: str
    consumer_topic: str
    consumer_callback: Callable
    producer_topic: str


logging.basicConfig(
    level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s"
)
logger = logging.getLogger(__name__)


def create_consumer(bootstrap_servers: list[str], group_id: str):
    """Step 1: Create Kafka consumer"""
    consumer = KafkaConsumer(
        bootstrap_servers=bootstrap_servers,
        group_id=group_id,
        auto_offset_reset="earliest",
        enable_auto_commit=False,  # Manual commit for precise control
        value_deserializer=lambda x: json.loads(x.decode("utf-8")),
        consumer_timeout_ms=5_000,  # 5 second timeout
        api_version=(3, 9),
    )

    return consumer


def create_producer(bootstrap_servers: list[str]):
    """Create Kafka producer for sending messages back on failure"""
    producer = KafkaProducer(
        bootstrap_servers=bootstrap_servers,
        value_serializer=lambda x: json.dumps(x, ensure_ascii=False).encode("utf-8"),
        enable_idempotence=True,
        api_version=(3, 9),
    )
    return producer


def wait_for_message(consumer: KafkaConsumer):
    """Step 3: Wait for exactly 1 message"""
    logger.info("Waiting for message...")

    while True:
        records = consumer.poll(timeout_ms=10_000, max_records=1, update_offsets=True)
        if not records:
            continue
        consumer.commit()
        logger.info(records)
        _, messages = records.popitem()
        if messages:
            return messages.pop()


def process_message(callback: ConsumerCallback, message: dict):
    """Step 5: Process the message (simulate long process)"""
    logger.info("Starting message processing...")

    success = callback(message)

    if success:
        logger.info("Message processed successfully")
        return True
    else:
        logger.warning("Message processing failed")
        return False


def send_message(producer: KafkaProducer, topic: str, message: dict):
    """Send message back to topic on processing failure"""
    producer.send(topic, value=message)
    producer.flush()  # Ensure message is sent


def run_cycle(
    consumer: KafkaConsumer,
    consumer_topic: str,
    consumer_callback: ConsumerCallback,
    producer: KafkaProducer,
    producer_topic: str,
):
    """Run one complete cycle of the process"""
    logger.info("=" * 50)
    logger.info("Starting new cycle")

    # Step 2: Subscribe
    consumer.subscribe([consumer_topic])

    # Step 3: Wait for 1 message
    message = wait_for_message(consumer)

    # Step 4: Unsubscribe when message is read
    consumer.unsubscribe()

    # Step 5: Process the message
    send_message(
        producer, producer_topic, {**message.value, "details": "process: init"}
    )
    success = process_message(consumer_callback, message.value)

    if not success:
        # TODO how to log why?
        send_message(
            producer, producer_topic, {**message.value, "details": "process: failed"}
        )
        return False

    send_message(
        producer, producer_topic, {**message.value, "details": "process: successed"}
    )
    return True


def cleanup(consumer, producer):
    """Clean shutdown"""
    if consumer:
        consumer.close()
    if producer:
        producer.close()
    logger.info("Consumer stopped")


def main(setup: Setup):
    """Main function - Step 1: Consumer creation and continuous cycling"""
    logger.info("Starting Simple Kafka Consumer")
    logger.info(setup)

    # Step 1: Create consumer and producer
    consumer = create_consumer(setup.bootstrap_servers, setup.consumer_group_id)
    if not consumer:
        return

    producer = create_producer(setup.bootstrap_servers)
    if not producer:
        consumer.close()
        return

    logger.info(f"Processing messages from topic: {setup.consumer_topic}")
    logger.info("Press Ctrl+C to stop")

    try:
        cycle_count = 0
        cycle_cont_error = 0
        while True:
            cycle_count += 1
            logger.info(f"\n🔄 Cycle #{cycle_count}")

            if not run_cycle(
                consumer,
                setup.consumer_topic,
                setup.consumer_callback,
                producer,
                setup.producer_topic,
            ):
                cycle_cont_error += 1
                logger.error(f"Cycle failed, try {cycle_cont_error}...")
                if cycle_cont_error > 10:
                    logger.error("Cycle failed, stopping...")
                    break
                continue

            # Small delay between cycles
            time.sleep(1)
            cycle_cont_error = 0

    except KeyboardInterrupt:
        logger.info("\nInterrupted by user")
    except Exception as e:
        logger.error(f"Unexpected error: {e}")
    finally:
        cleanup(consumer, producer)
