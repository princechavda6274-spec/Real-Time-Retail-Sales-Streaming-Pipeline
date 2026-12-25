import json
import random
import time
from datetime import datetime
from kafka import KafkaProducer

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    key_serializer=lambda k: k.encode("utf-8"),
)

stores = ["S01", "S02", "S03", "S04", "S05"]
products = {"Milk": 60, "Bread": 40, "Rice": 120, "Oil": 150, "Soap": 35}


def make_bad(sale):
    kind = random.choice(["no_store", "neg_price", "text_price"])
    if kind == "no_store":
        sale["store_id"] = ""
    elif kind == "neg_price":
        sale["price"] = -sale["price"]
    else:
        sale["price"] = "abc"
    return sale


sale_id = 1000
while True:
    sale_id += 1
    store = random.choice(stores)
    product = random.choice(list(products))
    sale = {
        "sale_id": sale_id,
        "store_id": store,
        "product": product,
        "quantity": random.randint(1, 5),
        "price": products[product],
        "timestamp": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
    }
    is_bad = random.random() < 0.1
    if is_bad:
        sale = make_bad(sale)
    producer.send("retail-sales", key=store, value=sale)
    print("Sent:", sale)
    if not is_bad and random.random() < 0.05:
        producer.send("retail-sales", key=store, value=sale)
        print("DUP Sent:", sale)
    time.sleep(1)
