# Kafka Window Watermark Example

This project demonstrates how PySpark handles windowing and late-arriving data (watermarking) with Kafka.

## Prerequisites
- Aiven Kafka credentials set in your environment variables (`AIVEN_KAFKA_BOOTSTRAP`, `AIVEN_KAFKA_USN`, `AIVEN_KAFKA_PASS`).
- The `ca.pem` certificate placed in the parent directory (`../ca.pem`).

## How to Run

To observe how watermarking handles late events, you must run the consumer (`watermark.py`) and the producer (`sh_producer.sh`) in parallel.

### 1. Start the PySpark Consumer (VS Code Terminal)
Open a terminal in VS Code and run the PySpark consumer:
```bash
python watermark.py
```
Leave this running so you can observe the streaming batches update in real-time.

### 2. Start the Kafka Producer (Separate Terminal)
Open a separate terminal window and start the interactive producer script:
```bash
./sh_producer.sh
```

### 3. Send Test Events
In the producer terminal, copy and paste the JSON strings found in the comments of `sh_producer.sh` one after the other. Press **Enter** after each line:

```json
partition2:{"name":"Beans","price":10,"ts":"2026-09-14T10:00:00"}
partition2:{"name":"Beans","price":10,"ts":"2026-09-14T10:00:15"}
partition2:{"name":"Beans","price":10,"ts":"2026-09-14T10:00:25"}
partition2:{"name":"Beans","price":20,"ts":"2026-09-14T10:01:00"}
partition2:{"name":"Beans","price":20,"ts":"2026-09-14T09:01:00"}
partition2:{"name":"tomato","price":15,"ts":"2026-09-14T09:00:05"}
partition2:{"name":"tomato","price":20,"ts":"2026-09-14T10:01:00"}
```

### 4. Observe the Results
Watch the VS Code terminal running `watermark.py`. As you send events through the shell producer, PySpark will aggregate them into time windows and you'll see how it treats on-time vs. late-arriving events based on the 30-second watermark!

