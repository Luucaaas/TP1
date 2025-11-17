import json
import random
import time
from datetime import datetime
from kafka import KafkaProducer
from kafka.errors import KafkaError

# Configuration
KAFKA_BROKER = 'localhost:9092'
KAFKA_TOPIC = 'smart-city-sensors'
SENSOR_IDS = ["sensor_001", "sensor_002", "sensor_003", "sensor_004", "sensor_005"]

def generate_sensor_data(sensor_id):
    """
    Génère des données simulées pour un capteur donné
    
    Args:
        sensor_id (str): Identifiant unique du capteur
    
    Returns:
        dict: Données du capteur au format JSON
    """
    data = {
        "sensor_id": sensor_id,
        "timestamp": datetime.utcnow().isoformat() + "Z",  # Format ISO 8601
        "temperature": round(random.uniform(15.0, 30.0), 2),  # Température entre 15°C et 30°C
        "humidity": round(random.uniform(30.0, 80.0), 2),      # Humidité entre 30% et 80%
        "co2_level": random.randint(350, 800),                 # CO2 entre 350 et 800 ppm
        "light_intensity": random.randint(100, 1000)           # Luminosité entre 100 et 1000 lux
    }
    return data

def create_kafka_producer():
    """
    Crée et configure un producteur Kafka
    
    Returns:
        KafkaProducer: Instance du producteur Kafka configuré
    """
    try:
        producer = KafkaProducer(
            bootstrap_servers=[KAFKA_BROKER],
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),  # Sérialisation JSON en UTF-8
            acks='all',  # Attendre l'accusé de réception de tous les réplicas
            retries=3,   # Nombre de tentatives en cas d'échec
            max_in_flight_requests_per_connection=1  # Pour garantir l'ordre des messages
        )
        print(f"✅ Connexion à Kafka établie sur {KAFKA_BROKER}")
        return producer
    except Exception as e:
        print(f"❌ Erreur lors de la connexion à Kafka: {e}")
        return None

def on_send_success(record_metadata):
    """
    Callback appelé en cas de succès d'envoi
    """
    print(f"✅ Message envoyé - Topic: {record_metadata.topic}, Partition: {record_metadata.partition}, Offset: {record_metadata.offset}")

def on_send_error(excp):
    """
    Callback appelé en cas d'erreur d'envoi
    """
    print(f"❌ Erreur lors de l'envoi: {excp}")

def main():
    """
    Fonction principale qui génère et envoie en continu des données de capteurs vers Kafka
    """
    print("🌆 Démarrage du générateur de données Smart City")
    print(f"📡 {len(SENSOR_IDS)} capteurs actifs: {', '.join(SENSOR_IDS)}")
    print(f"🔗 Topic Kafka: {KAFKA_TOPIC}")
    print("-" * 80)
    
    # Création du producteur Kafka
    producer = create_kafka_producer()
    
    if producer is None:
        print("⛔ Impossible de démarrer sans connexion Kafka")
        return
    
    message_count = 0
    
    try:
        while True:
            # Sélectionne un capteur aléatoire
            sensor_id = random.choice(SENSOR_IDS)
            
            # Génère les données
            sensor_data = generate_sensor_data(sensor_id)
            
            # Affiche les données dans la console
            print(f"\n[{sensor_data['timestamp']}] {sensor_id}")
            print(f"  🌡️  Température: {sensor_data['temperature']}°C")
            print(f"  💧 Humidité: {sensor_data['humidity']}%")
            print(f"  🏭 CO2: {sensor_data['co2_level']} ppm")
            print(f"  💡 Luminosité: {sensor_data['light_intensity']} lux")
            
            # Envoie vers Kafka
            try:
                future = producer.send(KAFKA_TOPIC, value=sensor_data)
                future.add_callback(on_send_success)
                future.add_errback(on_send_error)
                message_count += 1
                print(f"📤 Message #{message_count} envoyé à Kafka")
            except Exception as e:
                print(f"❌ Erreur lors de l'envoi à Kafka: {e}")
            
            print("-" * 80)
            
            # Attend entre 1 et 3 secondes avant la prochaine génération
            time.sleep(random.uniform(1, 3))
            
    except KeyboardInterrupt:
        print(f"\n⛔ Arrêt du générateur de données")
        print(f"📊 Total de messages envoyés: {message_count}")
    finally:
        # Fermeture propre du producteur
        if producer:
            producer.flush()  # Envoie tous les messages en attente
            producer.close()
            print("🔒 Connexion Kafka fermée")

if __name__ == "__main__":
    main()