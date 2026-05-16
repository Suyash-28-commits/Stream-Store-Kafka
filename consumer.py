from confluent_kafka import Consumer
import json

consumer = Consumer(
    {
        'bootstrap.servers':'localhost:9092',
        'group.id' : 'order-tracker',
        'auto.offset.reset' : 'earliest'
    }
)

consumer.subscribe(["orders"])
print("Consumer is running and subscriber to orders topic")

try:
    while True:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            print(f"error: {msg.error()}")
            continue
    
        value = msg.value().decode("utf-8")
        order = json.loads(value)
        print(f"Recieved order : {order}")
except KeyboardInterrupt:
    print("Consumer shut down")

finally:
    consumer.close()