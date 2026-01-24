#!/usr/bin/env python3
"""
Teste Automatizado - Publisher/Subscriber OPC UA PubSub
Valida que a comunicação funciona corretamente

Uso:
    python test_pubsub.py [broker_ip]

Este script:
1. Inicia um subscriber em thread separada
2. Publica N mensagens
3. Verifica se todas foram recebidas
4. Mostra relatório de validação
"""

import sys
import os
import time
import threading
from datetime import datetime

# Adiciona a pasta pai ao path
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), '..', 'src')))

from opcua_pubsub import (
    OPCUAPublisher, OPCUASubscriber,
    NetworkMessage, DataValue, StatusCode
)


# =============================================================================
# Configuração do Teste
# =============================================================================

BROKER_IP = "localhost"
BROKER_PORT = 1883
TEST_TOPIC = "opcua/test/validation"
PUBLISHER_ID = "Test-Publisher"
NUM_MESSAGES = 10
PUBLISH_INTERVAL = 0.5  # segundos


# =============================================================================
# Variáveis Globais para Coleta de Resultados
# =============================================================================

received_messages = []
received_lock = threading.Lock()
test_complete = threading.Event()


# =============================================================================
# Callbacks do Subscriber
# =============================================================================

def on_test_message(network_msg: NetworkMessage, topic: str):
    """Callback para mensagens do teste."""
    with received_lock:
        received_messages.append({
            "timestamp": datetime.now(),
            "message_id": network_msg.message_id,
            "publisher_id": network_msg.publisher_id,
            "sequence": network_msg.messages[0].sequence_number if network_msg.messages else 0,
            "fields": network_msg.messages[0].get_fields() if network_msg.messages else []
        })
    
    seq = network_msg.messages[0].sequence_number if network_msg.messages else 0
    print(f"  [RX] Seq {seq} recebida")


# =============================================================================
# Threads
# =============================================================================

def subscriber_thread(broker_ip: str):
    """Thread do subscriber."""
    subscriber = OPCUASubscriber(
        subscriber_id="Test-Subscriber",
        broker_address=broker_ip,
        port=BROKER_PORT
    )
    
    subscriber.on_message(on_test_message)
    
    if not subscriber.connect():
        print("[ERRO] Subscriber falhou ao conectar")
        return
    
    subscriber.subscribe(f"{TEST_TOPIC}/#")
    
    # Aguarda teste completar
    while not test_complete.is_set():
        time.sleep(0.1)
    
    time.sleep(1)  # Aguarda últimas mensagens
    subscriber.disconnect()


# =============================================================================
# Teste Principal
# =============================================================================

def run_test(broker_ip: str) -> bool:
    """Executa o teste de validação."""
    
    print("\n" + "=" * 60)
    print("TESTE DE VALIDAÇÃO OPC UA PubSub")
    print("=" * 60)
    print(f"Broker:     {broker_ip}:{BROKER_PORT}")
    print(f"Tópico:     {TEST_TOPIC}")
    print(f"Mensagens:  {NUM_MESSAGES}")
    print(f"Intervalo:  {PUBLISH_INTERVAL}s")
    print("=" * 60)
    
    # Limpa resultados anteriores
    received_messages.clear()
    test_complete.clear()
    
    # Inicia subscriber em thread separada
    print("\n[1/4] Iniciando subscriber...")
    sub_thread = threading.Thread(target=subscriber_thread, args=(broker_ip,), daemon=True)
    sub_thread.start()
    time.sleep(1)  # Aguarda subscriber conectar
    
    # Cria publisher
    print("[2/4] Iniciando publisher...")
    publisher = OPCUAPublisher(
        publisher_id=PUBLISHER_ID,
        broker_address=broker_ip,
        port=BROKER_PORT,
        base_topic=TEST_TOPIC
    )
    
    if not publisher.connect():
        print("[ERRO] Publisher falhou ao conectar")
        test_complete.set()
        return False
    
    time.sleep(0.5)
    
    # Publica mensagens
    print(f"[3/4] Publicando {NUM_MESSAGES} mensagens...")
    sent_sequences = []
    
    for i in range(NUM_MESSAGES):
        data = {
            "TestValue": DataValue(i * 10),
            "Counter": DataValue(i + 1),
            "Status": DataValue("OK" if i % 2 == 0 else "Warning")
        }
        
        success = publisher.publish(dataset_writer_id=1, data=data)
        if success:
            sent_sequences.append(publisher.sequence_number)
            print(f"  [TX] Seq {publisher.sequence_number} enviada")
        else:
            print(f"  [TX] Seq {i+1} FALHOU")
        
        time.sleep(PUBLISH_INTERVAL)
    
    # Aguarda recepção
    print("[4/4] Aguardando recepção...")
    time.sleep(2)
    
    # Sinaliza fim do teste
    test_complete.set()
    publisher.disconnect()
    
    # Aguarda thread do subscriber
    sub_thread.join(timeout=3)
    
    # Analisa resultados
    return analyze_results(sent_sequences)


def analyze_results(sent_sequences: list) -> bool:
    """Analisa e reporta resultados do teste."""
    
    print("\n" + "=" * 60)
    print("RESULTADOS DO TESTE")
    print("=" * 60)
    
    num_sent = len(sent_sequences)
    num_received = len(received_messages)
    
    # Verifica sequências recebidas
    received_sequences = [m["sequence"] for m in received_messages]
    
    # Calcula métricas
    missing = set(sent_sequences) - set(received_sequences)
    duplicates = len(received_sequences) - len(set(received_sequences))
    out_of_order = 0
    
    for i in range(1, len(received_sequences)):
        if received_sequences[i] < received_sequences[i-1]:
            out_of_order += 1
    
    # Taxa de sucesso
    success_rate = (num_received / num_sent * 100) if num_sent > 0 else 0
    
    # Relatório
    print(f"  Mensagens enviadas:    {num_sent}")
    print(f"  Mensagens recebidas:   {num_received}")
    print(f"  Taxa de sucesso:       {success_rate:.1f}%")
    print(f"  Mensagens perdidas:    {len(missing)}")
    print(f"  Mensagens duplicadas:  {duplicates}")
    print(f"  Fora de ordem:         {out_of_order}")
    
    if missing:
        print(f"  Sequências perdidas:   {sorted(missing)}")
    
    # Verifica campos
    if received_messages:
        sample = received_messages[0]
        print(f"\n  Campos recebidos:      {sample['fields']}")
        print(f"  Publisher validado:    {sample['publisher_id'] == PUBLISHER_ID}")
    
    # Resultado final
    print("\n" + "-" * 60)
    
    all_received = num_received >= num_sent
    no_errors = len(missing) == 0 and duplicates == 0
    
    if all_received and no_errors:
        print("✅ TESTE PASSOU - Comunicação OPC UA PubSub funcionando!")
        return True
    else:
        print("❌ TESTE FALHOU - Verifique a configuração")
        if missing:
            print(f"   → {len(missing)} mensagens não foram recebidas")
        if duplicates:
            print(f"   → {duplicates} mensagens duplicadas")
        return False


# =============================================================================
# Main
# =============================================================================

def main():
    global BROKER_IP
    
    if len(sys.argv) > 1:
        BROKER_IP = sys.argv[1]
    
    try:
        success = run_test(BROKER_IP)
        sys.exit(0 if success else 1)
    
    except KeyboardInterrupt:
        print("\n[INFO] Teste interrompido pelo usuário")
        test_complete.set()
        sys.exit(1)
    
    except Exception as e:
        print(f"\n[ERRO] Exceção durante teste: {e}")
        import traceback
        traceback.print_exc()
        test_complete.set()
        sys.exit(1)


if __name__ == "__main__":
    main()