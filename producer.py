from confluent_kafka import Producer
import uuid
import json

producer = Producer(
    {
        'bootstrap.servers':'localhost:9092'
    }
)

#order event
order = {
    "order_id": str(uuid.uuid4()),
    "user":"suyash",
    "item":"pizza",
    "quantity": 2
}

order1 = {
    "order_id": str(uuid.uuid4()),
    "user":"riya",
    "item":"burger",
    "quantity": 1
}


#encoded json into bytes
value = json.dumps(order).encode("utf-8")
value1 = json.dumps(order1).encode("utf-8")

#delivery report callback
def delivery_report(err , msg):
    if err:
        print(f"Delivery failed due to error: {err}")
    else:
        print(f"Delivered {msg.value().decode("utf-8")}")
        print(f"Delivered to {msg.topic()} and partition {msg.partition()} at offset {msg.offset()}")

#producing of events
producer.produce(
    topic="orders",
    value=value,
    callback=delivery_report
)

producer.produce(
    topic="orders",
    value=value1,
    callback=delivery_report
)


producer.flush()

