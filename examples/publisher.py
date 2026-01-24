#!/usr/bin/env python3
"""
Exemplo de Publisher OPC UA PubSub - CPython
Publica mensagens no formato OPC UA Part 14 JSON/MQTT

Uso:
    python publisher.py [broker_ip]

Exemplo:
    python publisher.py 192.168.0.100
    python publisher.py localhost
"""

import sys
import os
import time
import random

# Adiciona a pasta pai ao path para importar a lib
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), '..', 'src')))

from opcua_pubsub import OPCUAPublisher, DataValue, StatusCode


# =============================================================================
# Configuração
# =============================================================================

BROKER_IP = "localhost"  # Será sobrescrito por argumento
BROKER_PORT = 1883
PUBLISH_TOPIC = "opcua/json/data"
PUBLISHER_ID = "CPython-Publisher-001"
DATASET_WRITER_ID = 1
PUBLISH_INTERVAL = 2.0  # segundos


# =============================================================================
# Simulação de Sensores
# =============================================================================

def read_temperature() -> float:
    """Simula leitura de sensor de temperatura."""
    return round(20.0 + random.uniform(-5.0, 15.0), 2)


def read_humidity() -> float:
    """Simula leitura de sensor de umidade."""
    return round(50.0 + random.uniform(-10.0, 30.0), 2)


def read_pressure() -> float:
    """Simula leitura de sensor de pressão (hPa)."""
    return round(1013.25 + random.uniform(-20.0, 20.0), 2)


# =============================================================================
# Main
# =============================================================================

def main():
    global BROKER_IP
    
    # Verifica argumento de linha de comando
    if len(sys.argv) > 1:
        BROKER_IP = sys.argv[1]
    
    print("=" * 60)
    print("OPC UA PubSub Publisher - CPython")
    print("=" * 60)
    print(f"Broker:      {BROKER_IP}:{BROKER_PORT}")
    print(f"Tópico:      {PUBLISH_TOPIC}")
    print(f"PublisherId: {PUBLISHER_ID}")
    print(f"Intervalo:   {PUBLISH_INTERVAL}s")
    print("=" * 60)
    
    # Cria publisher
    publisher = OPCUAPublisher(
        publisher_id=PUBLISHER_ID,
        broker_address=BROKER_IP,
        port=BROKER_PORT,
        base_topic=PUBLISH_TOPIC
    )
    
    # Conecta
    print("\n[INFO] Conectando ao broker...")
    if not publisher.connect():
        print("[ERRO] Falha ao conectar ao broker!")
        print("[DICA] Verifique se o Mosquitto está rodando")
        sys.exit(1)
    
    print("[INFO] Conectado! Iniciando publicação...")
    print("[INFO] Pressione Ctrl+C para parar\n")
    
    try:
        while True:
            # Lê sensores (simulados)
            temp = read_temperature()
            humidity = read_humidity()
            pressure = read_pressure()
            
            # Determina status (simula falha ocasional)
            temp_status = StatusCode.Good
            if temp > 30:
                temp_status = StatusCode.Uncertain  # Valor alto, incerto
            
            # Monta dados para publicação
            data = {
                "Temperature": DataValue(temp, status_code=temp_status),
                "Humidity": DataValue(humidity),
                "Pressure": DataValue(pressure),
                "DeviceStatus": DataValue("Online")
            }
            
            # Publica
            success = publisher.publish(
                dataset_writer_id=DATASET_WRITER_ID,
                data=data
            )
            
            if success:
                status_str = "⚠️" if temp_status != StatusCode.Good else "✓"
                print(f"[{publisher.sequence_number:04d}] {status_str} "
                      f"Temp={temp}°C, Hum={humidity}%, Press={pressure}hPa")
            else:
                print(f"[{publisher.sequence_number:04d}] ✗ Falha ao publicar")
            
            time.sleep(PUBLISH_INTERVAL)
    
    except KeyboardInterrupt:
        print("\n\n[INFO] Parando publisher...")
    finally:
        publisher.disconnect()
        print(f"[INFO] Total de mensagens enviadas: {publisher.sequence_number}")
        print("[INFO] Publisher desconectado.")


if __name__ == "__main__":
    main()