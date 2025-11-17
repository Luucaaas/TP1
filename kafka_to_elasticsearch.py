import json
from kafka import KafkaConsumer
from kafka.errors import KafkaError
from elasticsearch import Elasticsearch
from elasticsearch.helpers import bulk
import time

# Configuration Kafka
KAFKA_BROKER = 'localhost:9092'
KAFKA_TOPIC = 'smart-city-sensors'
KAFKA_GROUP_ID = 'elasticsearch-consumer-group'

# Configuration Elasticsearch
ELASTICSEARCH_HOST = 'http://localhost:9200'
ELASTICSEARCH_INDEX = 'sensors_data'

def create_kafka_consumer():
    """
    Crée et configure un consommateur Kafka
    
    Returns:
        KafkaConsumer: Instance du consommateur Kafka configuré
    """
    try:
        consumer = KafkaConsumer(
            KAFKA_TOPIC,
            bootstrap_servers=[KAFKA_BROKER],
            auto_offset_reset='earliest',  # Lire depuis le début si pas d'offset sauvegardé
            enable_auto_commit=True,        # Commit automatique des offsets
            group_id=KAFKA_GROUP_ID,
            value_deserializer=lambda x: json.loads(x.decode('utf-8'))  # Désérialisation JSON
        )
        print(f"✅ Connexion au consommateur Kafka établie")
        print(f"📥 Écoute du topic: {KAFKA_TOPIC}")
        print(f"👥 Groupe de consommateurs: {KAFKA_GROUP_ID}")
        return consumer
    except Exception as e:
        print(f"❌ Erreur lors de la connexion à Kafka: {e}")
        return None

def create_elasticsearch_client():
    """
    Crée et configure un client Elasticsearch
    
    Returns:
        Elasticsearch: Instance du client Elasticsearch configuré
    """
    try:
        es = Elasticsearch([ELASTICSEARCH_HOST])
        
        # Vérifie la connexion
        if es.ping():
            print(f"✅ Connexion à Elasticsearch établie sur {ELASTICSEARCH_HOST}")
            info = es.info()
            print(f"📊 Elasticsearch version: {info['version']['number']}")
            return es
        else:
            print(f"❌ Impossible de se connecter à Elasticsearch")
            return None
    except Exception as e:
        print(f"❌ Erreur lors de la connexion à Elasticsearch: {e}")
        return None

def create_index_if_not_exists(es):
    """
    Crée l'index Elasticsearch s'il n'existe pas déjà
    
    Args:
        es (Elasticsearch): Client Elasticsearch
    """
    try:
        if not es.indices.exists(index=ELASTICSEARCH_INDEX):
            # Définition du mapping (optionnel mais recommandé)
            mapping = {
                "mappings": {
                    "properties": {
                        "sensor_id": {"type": "keyword"},
                        "timestamp": {"type": "date"},
                        "temperature": {"type": "float"},
                        "humidity": {"type": "float"},
                        "co2_level": {"type": "integer"},
                        "light_intensity": {"type": "integer"}
                    }
                }
            }
            es.indices.create(index=ELASTICSEARCH_INDEX, body=mapping)
            print(f"✅ Index '{ELASTICSEARCH_INDEX}' créé avec succès")
        else:
            print(f"ℹ️  Index '{ELASTICSEARCH_INDEX}' existe déjà")
    except Exception as e:
        print(f"❌ Erreur lors de la création de l'index: {e}")

def index_document(es, document):
    """
    Indexe un document dans Elasticsearch
    
    Args:
        es (Elasticsearch): Client Elasticsearch
        document (dict): Document à indexer
        
    Returns:
        bool: True si succès, False sinon
    """
    try:
        # Création d'un ID unique basé sur sensor_id et timestamp
        doc_id = f"{document['sensor_id']}_{document['timestamp']}"
        
        response = es.index(
            index=ELASTICSEARCH_INDEX,
            id=doc_id,
            document=document
        )
        
        return response['result'] in ['created', 'updated']
    except Exception as e:
        print(f"❌ Erreur lors de l'indexation: {e}")
        return False

def main():
    """
    Fonction principale qui consomme les messages Kafka et les indexe dans Elasticsearch
    """
    print("🔄 Démarrage du consommateur Kafka → Elasticsearch")
    print("-" * 80)
    
    # Création du consommateur Kafka
    consumer = create_kafka_consumer()
    if consumer is None:
        print("⛔ Impossible de démarrer sans consommateur Kafka")
        return
    
    # Création du client Elasticsearch
    es = create_elasticsearch_client()
    if es is None:
        print("⛔ Impossible de démarrer sans connexion Elasticsearch")
        consumer.close()
        return
    
    # Création de l'index si nécessaire
    create_index_if_not_exists(es)
    
    print("-" * 80)
    print("🎧 En attente de messages...")
    print("(Appuyez sur Ctrl+C pour arrêter)")
    print("-" * 80)
    
    message_count = 0
    success_count = 0
    error_count = 0
    
    try:
        for message in consumer:
            message_count += 1
            
            # Récupère les données du message
            sensor_data = message.value
            
            print(f"\n📨 Message #{message_count} reçu (Offset: {message.offset})")
            print(f"   Capteur: {sensor_data['sensor_id']}")
            print(f"   Timestamp: {sensor_data['timestamp']}")
            print(f"   🌡️  Température: {sensor_data['temperature']}°C")
            print(f"   💧 Humidité: {sensor_data['humidity']}%")
            print(f"   🏭 CO2: {sensor_data['co2_level']} ppm")
            print(f"   💡 Luminosité: {sensor_data['light_intensity']} lux")
            
            # Indexe dans Elasticsearch
            if index_document(es, sensor_data):
                success_count += 1
                print(f"   ✅ Indexé dans Elasticsearch (Total: {success_count})")
            else:
                error_count += 1
                print(f"   ❌ Échec de l'indexation (Total erreurs: {error_count})")
            
            print("-" * 80)
            
    except KeyboardInterrupt:
        print(f"\n⛔ Arrêt du consommateur")
        print(f"\n📊 Statistiques:")
        print(f"   Messages reçus: {message_count}")
        print(f"   Succès: {success_count}")
        print(f"   Erreurs: {error_count}")
    finally:
        # Fermeture propre
        if consumer:
            consumer.close()
            print("🔒 Connexion Kafka fermée")
        if es:
            es.close()
            print("🔒 Connexion Elasticsearch fermée")

if __name__ == "__main__":
    main()