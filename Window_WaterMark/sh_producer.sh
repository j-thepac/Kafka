


#!/bin/bash
## Run in different shell seperate window

../../kafka_2.13-4.3.1/bin/kafka-console-producer.sh \
  --bootstrap-server "${AIVEN_KAFKA_BOOTSTRAP}" \
  --topic veg_prices\
  --property parse.key=true \
  --property key.separator=: \
  --command-property security.protocol=SASL_SSL \
  --command-property sasl.mechanism=PLAIN \
  --command-property "sasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required username=\"${AIVEN_KAFKA_USN}\" password=\"${AIVEN_KAFKA_PASS}\";" \
  --command-property ssl.truststore.type=PEM \
  --command-property ssl.truststore.location="../ca.pem"




# partition2:{"name":"Beans","price":10,"ts":"2026-09-14T10:00:00"}
# partition2:{"name":"Beans","price":10,"ts":"2026-09-14T10:00:15"}
# partition2:{"name":"Beans","price":10,"ts":"2026-09-14T10:00:25"}
# partition2:{"name":"Beans","price":20,"ts":"2026-09-14T10:01:00"}
# partition2:{"name":"Beans","price":20,"ts":"2026-09-14T09:01:00"}

#partition2:{"name":"tomato","price":15,"ts":"2026-09-14T09:00:05"}   ← too late
# partition2:{"name":"tomato","price":20,"ts":"2026-09-14T10:01:00"}

