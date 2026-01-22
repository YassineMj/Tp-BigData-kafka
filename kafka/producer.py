from kafka import KafkaProducer, errors
import json
import random
import time
import uuid
import datetime as dt

TOPIC = "transactions"

while True:
    try:
        producer = KafkaProducer(
            bootstrap_servers='kafka:9092',
            value_serializer=lambda v: json.dumps(v).encode('utf-8')
        )
        print("Connected to Kafka!")
        break
    except errors.NoBrokersAvailable:
        print("Kafka broker not available yet, retrying in 5s...")
        time.sleep(5)

def generate_transaction():
    villes = ["Paris", "Lyon", "Marseille", None]
    rues = ["Rue de Paris", "Rue Victor Hugo", None]

    return {
        "id_transaction": str(uuid.uuid4()),
        "type_transaction": random.choice(["achat", "remboursement", "transfert"]),
        "montant": round(random.uniform(10, 1000), 2),
        "devise": "USD",
        "date": dt.datetime.utcnow().isoformat(),
        "lieu": f"{random.choice(rues)}, {random.choice(villes)}",
        "moyen_paiement": random.choice(["carte", "virement", "especes", "erreur"])
    }

while True:
    transaction = generate_transaction()
    producer.send(TOPIC, value=transaction)
    print("Sent:", transaction)
    time.sleep(2)
