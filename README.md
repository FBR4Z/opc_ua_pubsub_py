```markdown
# OPC UA PubSub Python (JSON over MQTT)

> **Implementação de Referência da Especificação OPC UA Part 14**
> **Foco:** Interoperabilidade JSON e Transporte MQTT para Gateways e Desktops.

Esta biblioteca fornece uma implementação em Python (CPython) das estruturas de dados e mecanismos de transporte definidos na especificação **OPC UA Part 14 (PubSub)**. O projeto inclui ferramentas de validação cruzada utilizando a stack oficial em C (`open62541`) para garantir a conformidade normativa dos dados gerados.

---

## 📂 Estrutura do Projeto

```text
opc_ua_pubsub_py/
├── Makefile                   # Automação de compilação (Validadores C)
├── requirements.txt           # Dependências Python (paho-mqtt)
├── README.md                  # Este arquivo
│
├── src/
│   └── opcua_pubsub.py        # BIBLIOTECA: Lógica Core e Transporte MQTT
│
├── examples/
│   └── publisher.py           # EXEMPLO: Script de uso (Publisher)
│
└── tests/
    └── validator_c/
        └── subscriber.c       # VALIDADOR: Código C (open62541) para testes

```

---

## 📋 Status de Conformidade (Part 14)

Esta implementação foca estritamente no perfil **JSON over MQTT**. Abaixo está a matriz de conformidade atual em relação à norma IEC 62541-14.

### ✅ Funcionalidades Implementadas

| Profile / Feature | Ref. Part 14 | Detalhes da Implementação |
| --- | --- | --- |
| **PubSub Base Information Model** | §6.2 | Classes `DataValue` (com StatusCode/Timestamp), `DataSetMessage` e `NetworkMessage`. |
| **JSON Encoding** | §7.2.3 | Serialização completa de `NetworkMessage` em formato JSON. |
| **JSON DataSetMessage** | §7.2.4 | Estrutura de Payload compatível com *Key/Value* mapping. |
| **Variant Data Types** | §6.2.2 | Suporte para `Int32`, `Double`, `String`, `Boolean` e `DateTime` (ISO 8601 UTC). |
| **MQTT Transport** | Anexo B | Mapeamento para protocolo MQTT (`opc.mqtt://`) utilizando `paho-mqtt`. |

### ❌ Funcionalidades Não Suportadas (Versão Atual)

* **UADP Encoding:** Codificação binária (Binary).
* **UDP Transport:** Transporte via UDP (Unicast/Multicast).
* **Security:** Assinatura e Criptografia.
* **Subscriber:** A biblioteca atua apenas como **Publisher**.

---

## 🛠️ Instalação

### Pré-requisitos

* **Python 3.10+**
* **GCC** e **Make** (para compilar o validador em C)
* **Broker MQTT** (Ex: Mosquitto) rodando localmente ou na rede.

### 1. Configurar Ambiente Python

Recomenda-se o uso de ambiente virtual (`venv`) para isolar as dependências.

```bash
# 1. Crie o ambiente virtual
python3 -m venv venv

# 2. Ative o ambiente
source venv/bin/activate

# 3. Instale as dependências
pip install paho-mqtt

```

### 2. Compilar o Validador em C (Opcional)

Para validar a conformidade dos dados gerados, o projeto inclui um subscriber em C que usa a biblioteca oficial `open62541`.

*Nota: Requer `libopen62541` instalada no sistema (ex: `sudo apt install libopen62541-dev`).*

```bash
make subscriber

```

---

## 🚀 Como Executar

### Passo 1: Iniciar o Broker e o Validador

Primeiro, garanta que seu Broker MQTT está rodando (ex: `mosquitto`). Depois, inicie o Validador C para "escutar" o tráfego:

```bash
# No terminal 1
./tests/validator_c/subscriber

```

*O validador ficará aguardando mensagens no tópico `opcua/json/#`.*

### Passo 2: Executar o Publisher Python

Este script usa a biblioteca em `src/` para gerar dados e enviar para o Broker.

> **Atenção:** Se o Broker não estiver no `localhost` (ex: rodando no Windows e você no WSL), edite `examples/publisher.py` e altere a variável `BROKER_IP`.

```bash
# No terminal 2 (com venv ativo)
python3 examples/publisher.py

```

### Resultado Esperado

No terminal do Validador C, você verá a confirmação da estrutura:

```text
=== Validação JSON NetworkMessage ===
MessageId:    ✓ PRESENTE
MessageType:  ✓ PRESENTE
PublisherId:  ✓ PRESENTE
Resultado:    ✓ VÁLIDO Part 14

```

---

## 🏗️ Arquitetura do Sistema

O diagrama abaixo ilustra como as classes Python mapeiam a estrutura da norma Part 14 e se conectam via MQTT.

```mermaid
classDiagram
    class NetworkMessage {
        +String MessageId
        +String MessageType
        +String PublisherId
        +List~DataSetMessage~ Messages
        +to_json()
    }

    class DataSetMessage {
        +UInt16 DataSetWriterId
        +UInt16 SequenceNumber
        +Dictionary Payload
    }

    class DataValue {
        +Variant Value
        +UInt32 StatusCode
        +DateTime SourceTimestamp
    }

    class MQTTTransport {
        +connect()
        +publish(topic, payload)
    }

    NetworkMessage *-- "1..*" DataSetMessage : contém
    DataSetMessage *-- "1..*" DataValue : contém
    MQTTTransport ..> NetworkMessage : envia

```

```

```
