# Confluent 

## Free account
1. Open Confluent 
2. FIll all Details 
3. In Credit Card details screen add promo "CONFLUENTDEV1"
4. Create Sample Data
5. To get Cluster IP  :
   - Confluent Home > Clusters > Cluster_0
   - Copy Boostrap Server
   - Generate APIkey and Secret Pair

## Code 
```
bootstrap_servers=""
api_key=""
api_secret=""
topic=""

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
