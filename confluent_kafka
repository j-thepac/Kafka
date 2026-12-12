# Confluent 

## Free account
1. Open Confluent 
2. FIll all Details 
3. In Credit Card details screen add promo "CONFLUENTDEV1"
4. Create Sample Data 

## Code 
```
import json
kafka_connection_json=dbutils.secrets.get(scope="finguard-scope",key="kafka_connection_details")
kafka_config=json.loads(kafka_connection_json)
bootstrap_servers=kafka_config['bootstrap_servers']
api_key=kafka_config['api_key']
api_secret=kafka_config['api_secret']
topic=kafka_config['topic']

jaas_config=f'kafkashaded.org.apache.kafka.common.security.plain.PlainLoginModule required username="{api_key}" password="{api_secret}";'

sample_batch=(spark.read.format("kafka")
      .option("kafka.bootstrap.servers",bootstrap_servers)
      .option("subscribe",topic)
      .option("kafka.security.protocol", "SASL_SSL")
      .option("kafka.sasl.mechanism", "PLAIN")
      .option("kafka.sasl.jaas.config", jaas_config)
      .option("startingOffsets","earliest")
      .load()
      )
```
