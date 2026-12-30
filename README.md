# Kafka Consumer Example

This project demonstrates a Kafka consumer based on the schema infrastructure and best practices described in the [Cloud Data Stack documentation](https://clouddatastack.com/learn/stack/02_streaming/02_01_streaming_infrastructure.html).

## Prerequisites

1. Clone the following repositories:
   - [streaming-kafka-cluster](https://github.com/clouddatastack/streaming-kafka-cluster)
   - [streaming-kafka-schemas](https://github.com/clouddatastack/streaming-kafka-schemas)

2. Ensure Kafka is running locally or in your environment.

3. Install the required Python dependencies:
   ```bash
   pip install -r requirements.txt
   ```

## Running the Consumer

1. Start the Kafka cluster using the `streaming-kafka-cluster` repository.
2. Ensure the schemas are registered using the `streaming-kafka-schemas` repository.
3. Run the consumer:
   ```bash
   python consumer.py
   ```