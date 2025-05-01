from kafka import KafkaConsumer, KafkaProducer
from kafka.errors import KafkaError
import json

# Define the topic and Kafka server
INPUT_TOPIC = 'example-topic'
OUTPUT_TOPIC = 'processed-topic'
KAFKA_SERVER = 'localhost:9092'
GROUP_ID = 'example-group'

# Initialize the Kafka consumer
consumer = KafkaConsumer(
    INPUT_TOPIC,
    bootstrap_servers=[KAFKA_SERVER],
    auto_offset_reset='earliest',
    enable_auto_commit=False,  # Manual offset management
    group_id=GROUP_ID,
    value_deserializer=lambda x: json.loads(x.decode('utf-8'))
)

# Initialize the Kafka producer with transactional settings
producer = KafkaProducer(
    bootstrap_servers=[KAFKA_SERVER],
    transactional_id='example-transactional-id',
    enable_idempotence=True,  # Ensure exactly-once semantics
    value_serializer=lambda x: json.dumps(x).encode('utf-8')
)

# Start the producer transaction
producer.init_transactions()

print(f"Listening to topic: {INPUT_TOPIC}")

# Consume messages from the topic
for message in consumer:
    try:
        # Begin a new transaction
        producer.begin_transaction()

        # Process the message (example: add a processed flag)
        processed_message = {
            'original': message.value,
            'processed': True
        }

        # Send the processed message to the output topic
        producer.send(OUTPUT_TOPIC, value=processed_message)

        # Commit the transaction (includes offset commit)
        producer.send_offsets_to_transaction(
            {consumer.assignment(): message.offset + 1},
            GROUP_ID
        )
        producer.commit_transaction()

        print(f"Processed and committed message: {message.value}")

    except KafkaError as e:
        # Abort the transaction in case of an error
        producer.abort_transaction()
        print(f"Error processing message: {e}")
