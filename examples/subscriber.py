#!/usr/bin/env python3
"""
Exemplo de Subscriber OPC UA PubSub - CPython
Recebe mensagens de qualquer publisher OPC UA PubSub JSON/MQTT

Uso:
    python subscriber.py [broker_ip]

Exemplo:
    python subscriber.py 192.168.0.100
    python subscriber.py localhost
"""

import sys
import os
from datetime import datetime

# Adiciona a pasta pai ao path para importar a lib
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), '..', 'src')))

from opcua_pubsub import OPCUASubscriber, NetworkMessage, DataValue, StatusCode


# =============================================================================
# Configuração
# =============================================================================

BROKER_IP = "localhost"  # Será sobrescrito por argumento de linha de comando
BROKER_PORT = 1883
SUBSCRIBE_TOPIC = "opcua/#"  # Recebe de todos os publishers OPC UA


# =============================================================================
# Callbacks
# =============================================================================

def on_message_received(network_msg: NetworkMessage, topic: str):
    """
    Callback para cada NetworkMessage recebida.
    Mostra informações detalhadas da mensagem.
    """
    timestamp = datetime.now().strftime("%H:%M:%S.%f")[:-3]
    
    print(f"\n{'='*60}")
    print(f"[{timestamp}] MENSAGEM RECEBIDA")
    print(f"{'='*60}")
    print(f"  Tópico:      {topic}")
    print(f"  MessageId:   {network_msg.message_id}")
    print(f"  MessageType: {network_msg.message_type}")
    print(f"  PublisherId: {network_msg.publisher_id}")
    
    for i, dsm in enumerate(network_msg.messages):
        print(f"\n  DataSetMessage [{i}]:")
        print(f"    DataSetWriterId: {dsm.dataset_writer_id}")
        print(f"    SequenceNumber:  {dsm.sequence_number}")
        print(f"    Campos ({len(dsm.get_fields())}):")
        
        for field_name in dsm.get_fields():
            dv = dsm.get_value(field_name)
            if dv:
                status_str = "Good" if StatusCode.is_good(dv.status_code) else f"0x{dv.status_code:08X}"
                print(f"      - {field_name}: {dv.value} [{status_str}]")


def on_data_received(publisher_id: str, field_name: str, data_value: DataValue):
    """
    Callback alternativo - chamado para cada campo individualmente.
    Útil para processamento simplificado de dados.
    """
    # Descomente para usar este callback em vez do on_message_received
    # timestamp = datetime.now().strftime("%H:%M:%S")
    # print(f"[{timestamp}] {publisher_id}/{field_name} = {data_value.value}")
    pass


def on_error(raw_payload: str, error: Exception):
    """
    Callback para erros de parsing.
    """
    print(f"\n[ERRO] Falha ao processar mensagem:")
    print(f"  Erro: {error}")
    print(f"  Payload: {raw_payload[:200]}...")


# =============================================================================
# Main
# =============================================================================

def main():
    global BROKER_IP
    
    # Verifica argumento de linha de comando
    if len(sys.argv) > 1:
        BROKER_IP = sys.argv[1]
    
    print("=" * 60)
    print("OPC UA PubSub Subscriber - CPython")
    print("=" * 60)
    print(f"Broker:  {BROKER_IP}:{BROKER_PORT}")
    print(f"Tópico:  {SUBSCRIBE_TOPIC}")
    print("=" * 60)
    
    # Cria subscriber
    subscriber = OPCUASubscriber(
        subscriber_id="CPython-Subscriber",
        broker_address=BROKER_IP,
        port=BROKER_PORT
    )
    
    # Configura callbacks
    subscriber.on_message(on_message_received)
    # subscriber.on_data(on_data_received)  # Alternativa
    subscriber.on_error(on_error)
    
    # Opcional: filtrar por publisher específico
    # subscriber.set_filter(publisher_id="ESP32-PUB-001")
    
    # Conecta
    print("\n[INFO] Conectando ao broker...")
    if not subscriber.connect():
        print("[ERRO] Falha ao conectar ao broker!")
        print("[DICA] Verifique se o Mosquitto está rodando")
        sys.exit(1)
    
    # Inscreve no tópico
    subscriber.subscribe(SUBSCRIBE_TOPIC)
    
    # Loop principal
    print("\n[INFO] Aguardando mensagens OPC UA PubSub...")
    print("[INFO] Pressione Ctrl+C para parar\n")
    
    try:
        subscriber.loop_forever()
    except KeyboardInterrupt:
        pass
    finally:
        # Mostra estatísticas
        stats = subscriber.get_stats()
        print(f"\n{'='*60}")
        print("ESTATÍSTICAS DA SESSÃO")
        print(f"{'='*60}")
        print(f"  Mensagens recebidas: {stats['received']}")
        print(f"  Mensagens válidas:   {stats['valid']}")
        print(f"  Mensagens inválidas: {stats['invalid']}")
        print(f"  Mensagens filtradas: {stats['filtered']}")
        print(f"  Erros de parsing:    {stats['errors']}")
        print(f"{'='*60}")
        
        subscriber.disconnect()
        print("[INFO] Subscriber desconectado.")


if __name__ == "__main__":
    main()