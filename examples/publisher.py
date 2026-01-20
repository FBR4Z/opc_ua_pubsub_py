import sys
import os
import time
import uuid

# Adiciona a pasta pai ao path para conseguir importar a lib 'src'
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '..', 'src')))

from opcua_pubsub import DataValue, DataSetMessage, NetworkMessage, MQTTTransport

# --- CONFIGURAÇÃO ---
# Se estiver no WSL e o broker no Windows, use o IP do Windows.
BROKER_IP = "192.168.0.xx" # <--- ATUALIZE AQUI SEU IP DO WINDOWS

def main():
    print("=== Teste da Biblioteca Separada (CPython) ===")
    
    # 1. Instancia o transporte
    transport = MQTTTransport(broker_address=BROKER_IP)
    transport.connect()
    
    seq = 1
    try:
        while True:
            # 2. Cria os dados (Lógica do usuário)
            temp = DataValue(value=20.0 + seq)
            hum = DataValue(value=60.0 + (seq % 5))
            
            # 3. Empacota na mensagem OPC UA (Usando as classes da lib)
            dsm = DataSetMessage(
                dataset_writer_id=1, 
                sequence_number=seq,
                payload={"Temperature": temp, "Humidity": hum}
            )
            
            nm = NetworkMessage(publisher_id="Python-Library-User")
            nm.messages.append(dsm)
            
            # 4. Envia
            json_str = nm.to_json()
            transport.publish(json_str)
            
            print(f"Enviado seq {seq}: {len(json_str)} bytes")
            seq += 1
            time.sleep(2)
            
    except KeyboardInterrupt:
        print("Parando...")

if __name__ == "__main__":
    main()