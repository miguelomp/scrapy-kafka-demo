#!/usr/bin/env python3

from consumer.container import main as kafka
from consumer.container import Setup
import logging
import time
import random

# Set up logging
logging.basicConfig(
    level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s"
)
logger = logging.getLogger(__name__)

# Configuration
TOPIC_CRAWL = "my-topic"
TOPIC_LOG = "my-log"
BOOTSTRAP_SERVERS = ["host.docker.internal:19092"]
GROUP_ID = "simple-consumer"


def process_message(message_value: dict):
    """Step 5: Process the message (simulate long process)"""
    logger.info("Starting message processing...")

    # Simulate long processing time
    time.sleep(random.randint(5, 20))  # Simulate 3 second processing

    # Your actual processing logic goes here
    # For demo, we'll simulate success/failure

    success = random.random() > 0.3  # 70% success rate

    if success:
        logger.info("Message processed successfully")
        return True
    else:
        logger.warning("Message processing failed")
        return False


def main():
    setup = Setup()
    setup.bootstrap_servers = BOOTSTRAP_SERVERS
    setup.consumer_group_id = GROUP_ID
    setup.consumer_topic = TOPIC_CRAWL
    setup.consumer_callback = process_message
    setup.producer_topic = TOPIC_LOG
    kafka(setup)


if __name__ == "__main__":
    main()
