#!/bin/bash
#partition2:{"name":"Beans","price":10,"ts":"2026-09-14T10:00:00"}

../../kafka_2.13-4.3.1/bin/kafka-console-producer.sh \
  --bootstrap-server "${AIVEN_KAFKA_BOOTSTRAP}" \
  --topic veg_prices\
  --property parse.key=true \
  --property key.separator=: \
  --command-property security.protocol=SASL_SSL \
  --command-property sasl.mechanism=PLAIN \
  --command-property "sasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required username=\"${AIVEN_KAFKA_USN}\" password=\"${AIVEN_KAFKA_PASS}\";" \
  --command-property ssl.truststore.type=PEM \
  --command-property ssl.truststore.location="ca.pem"



#---------------------CONSUMER---------------------
# ../../kafka_2.13-4.3.1/bin/kafka-console-consumer.sh \
#   --bootstrap-server "${KAFKA_BOOTSTRAP}" \
#   --topic veg_prices \
####   --group group-a \
#   --from-beginning \
#   --property print.key=true \
#   --property key.separator=: \
#   --command-property security.protocol=SASL_SSL \
#   --command-property sasl.mechanism=PLAIN \
#   --command-property "sasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required username=\"${KAFKA_USERNAME}\" password=\"${KAFKA_PASSWORD}\";" \
#   --command-property ssl.truststore.type=PEM \
#   --command-property ssl.truststore.location="${KAFKA_CA}"