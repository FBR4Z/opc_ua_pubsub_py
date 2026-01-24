"""
OPC UA PubSub - CPython Implementation
Implementação do OPC UA Part 14 (PubSub) sobre MQTT para Gateways e Desktops

Autor: Fábio
Projeto: Dissertação de Mestrado - UEA
Versão: 2.0 - Publisher + Subscriber

Referências:
- OPC UA Part 14: PubSub (IEC 62541-14)
- OPC UA Part 6: Mappings (JSON encoding)
"""

import json
import uuid
import time
from datetime import datetime, timezone
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Callable
from enum import IntEnum
import paho.mqtt.client as mqtt


# =============================================================================
# StatusCode - Códigos de qualidade OPC UA (Part 4)
# =============================================================================

class StatusCode(IntEnum):
    """Códigos de status OPC UA Part 4."""
    Good = 0x00000000
    Uncertain = 0x40000000
    Bad = 0x80000000
    BadSensorFailure = 0x80B10000
    BadCommunicationError = 0x80C00000
    BadOutOfRange = 0x803C0000
    BadNotConnected = 0x808A0000
    BadTimeout = 0x800A0000
    
    @classmethod
    def is_good(cls, code: int) -> bool:
        """Verifica se o status é Good."""
        return (code & 0xC0000000) == 0x00000000
    
    @classmethod
    def is_uncertain(cls, code: int) -> bool:
        """Verifica se o status é Uncertain."""
        return (code & 0xC0000000) == 0x40000000
    
    @classmethod
    def is_bad(cls, code: int) -> bool:
        """Verifica se o status é Bad."""
        return (code & 0xC0000000) == 0x80000000


# =============================================================================
# DataValue - Estrutura de valor OPC UA (Part 4)
# =============================================================================

@dataclass
class DataValue:
    """
    Representa um valor OPC UA com metadados.
    Baseado na estrutura DataValue do OPC UA Part 4.
    """
    value: Any = None
    status_code: StatusCode = StatusCode.Good
    source_timestamp: Optional[datetime] = None
    
    def __post_init__(self):
        if self.source_timestamp is None:
            self.source_timestamp = datetime.now(timezone.utc)
    
    def to_dict(self) -> Dict:
        """Converte para dicionário no formato OPC UA JSON."""
        result = {"Value": self.value}
        
        if self.source_timestamp:
            result["SourceTimestamp"] = self.source_timestamp.isoformat()
        
        # Só inclui StatusCode se não for Good (otimização Part 14)
        if self.status_code != StatusCode.Good:
            result["StatusCode"] = {"Code": int(self.status_code)}
        
        return result
    
    @classmethod
    def from_dict(cls, data: Dict) -> "DataValue":
        """Cria DataValue a partir de dicionário JSON."""
        if data is None:
            return cls()
        
        value = data.get("Value")
        
        # Parse StatusCode
        status_code = StatusCode.Good
        if "StatusCode" in data:
            sc = data["StatusCode"]
            if isinstance(sc, dict):
                status_code = StatusCode(sc.get("Code", 0))
            elif isinstance(sc, int):
                status_code = StatusCode(sc)
        
        # Parse Timestamp
        source_timestamp = None
        if "SourceTimestamp" in data:
            try:
                ts_str = data["SourceTimestamp"]
                # Remove 'Z' e parse
                if ts_str.endswith("Z"):
                    ts_str = ts_str[:-1] + "+00:00"
                source_timestamp = datetime.fromisoformat(ts_str)
            except (ValueError, TypeError):
                source_timestamp = datetime.now(timezone.utc)
        
        return cls(
            value=value,
            status_code=status_code,
            source_timestamp=source_timestamp
        )


# =============================================================================
# DataSetMessage - Mensagem de dataset OPC UA PubSub
# =============================================================================

@dataclass
class DataSetMessage:
    """
    Representa uma DataSetMessage do OPC UA PubSub.
    Contém os dados de um único DataSetWriter.
    """
    dataset_writer_id: int = 0
    sequence_number: int = 0
    payload: Dict[str, Any] = field(default_factory=dict)
    timestamp: Optional[str] = None
    status: Optional[int] = None
    
    def add_value(self, field_name: str, value: Any):
        """Adiciona um valor ao payload."""
        if isinstance(value, DataValue):
            self.payload[field_name] = value.to_dict()
        else:
            self.payload[field_name] = DataValue(value).to_dict()
    
    def get_value(self, field_name: str) -> Optional[DataValue]:
        """Retorna o DataValue de um campo."""
        if field_name in self.payload:
            return DataValue.from_dict(self.payload[field_name])
        return None
    
    def get_fields(self) -> List[str]:
        """Retorna lista de campos no payload."""
        return list(self.payload.keys())
    
    def to_dict(self) -> Dict:
        """Converte para dicionário no formato OPC UA JSON."""
        result = {
            "DataSetWriterId": self.dataset_writer_id,
            "SequenceNumber": self.sequence_number,
            "Payload": self.payload
        }
        if self.timestamp:
            result["Timestamp"] = self.timestamp
        if self.status is not None:
            result["Status"] = self.status
        return result
    
    @classmethod
    def from_dict(cls, data: Dict) -> "DataSetMessage":
        """Cria DataSetMessage a partir de dicionário."""
        if data is None:
            return cls()
        
        payload = data.get("Payload", {})
        
        # Suporta formato array (RawData encoding)
        if isinstance(payload, list):
            payload = {f"Field_{i}": v for i, v in enumerate(payload)}
        
        return cls(
            dataset_writer_id=data.get("DataSetWriterId", 0),
            sequence_number=data.get("SequenceNumber", 0),
            payload=payload,
            timestamp=data.get("Timestamp"),
            status=data.get("Status")
        )


# =============================================================================
# NetworkMessage - Mensagem de rede OPC UA PubSub (Part 14)
# =============================================================================

@dataclass
class NetworkMessage:
    """
    Representa uma NetworkMessage do OPC UA PubSub Part 14.
    Este é o envelope principal que contém uma ou mais DataSetMessages.
    """
    publisher_id: str = ""
    message_id: Optional[str] = None
    message_type: str = "ua-data"
    messages: List[DataSetMessage] = field(default_factory=list)
    
    # Campos opcionais Part 14
    data_set_class_id: Optional[str] = None
    
    def __post_init__(self):
        if self.message_id is None:
            self.message_id = str(uuid.uuid4())
    
    def add_dataset_message(self, msg: DataSetMessage):
        """Adiciona uma DataSetMessage."""
        self.messages.append(msg)
    
    def to_dict(self) -> Dict:
        """Converte para dicionário no formato OPC UA JSON (Part 14)."""
        result = {
            "MessageId": self.message_id,
            "MessageType": self.message_type,
            "PublisherId": self.publisher_id,
            "Messages": [m.to_dict() for m in self.messages]
        }
        if self.data_set_class_id:
            result["DataSetClassId"] = self.data_set_class_id
        return result
    
    def to_json(self) -> str:
        """Serializa para JSON string."""
        return json.dumps(self.to_dict())
    
    @classmethod
    def from_json(cls, json_str: str) -> "NetworkMessage":
        """Cria NetworkMessage a partir de JSON string."""
        try:
            data = json.loads(json_str)
            return cls.from_dict(data)
        except json.JSONDecodeError as e:
            raise ValueError(f"JSON inválido: {e}")
    
    @classmethod
    def from_dict(cls, data: Dict) -> "NetworkMessage":
        """Cria NetworkMessage a partir de dicionário."""
        if data is None:
            return cls()
        
        # Parse messages
        messages = []
        raw_messages = data.get("Messages", [])
        
        if isinstance(raw_messages, list):
            for m in raw_messages:
                messages.append(DataSetMessage.from_dict(m))
        elif isinstance(raw_messages, dict):
            # Formato com chaves (alguns publishers usam)
            messages.append(DataSetMessage.from_dict(raw_messages))
        
        return cls(
            publisher_id=str(data.get("PublisherId", "")),
            message_id=data.get("MessageId"),
            message_type=data.get("MessageType", "ua-data"),
            messages=messages,
            data_set_class_id=data.get("DataSetClassId")
        )


# =============================================================================
# MQTTTransport - Camada de transporte MQTT
# =============================================================================

class MQTTTransport:
    """
    Transporte MQTT para OPC UA PubSub.
    Suporta publish e subscribe.
    """
    
    def __init__(self, broker_address: str = "localhost", port: int = 1883,
                 client_id: Optional[str] = None, topic: str = "opcua/json/data"):
        self.broker = broker_address
        self.port = port
        self.topic = topic
        self.connected = False
        
        # Gera client_id único se não fornecido
        if client_id is None:
            client_id = f"opcua-py-{uuid.uuid4().hex[:8]}"
        
        # Cria cliente MQTT (API v2)
        self.client = mqtt.Client(
            mqtt.CallbackAPIVersion.VERSION2,
            client_id=client_id,
            protocol=mqtt.MQTTv311
        )
        
        # Callbacks internos
        self._on_message_callback = None
        self.client.on_connect = self._on_connect
        self.client.on_disconnect = self._on_disconnect
        self.client.on_message = self._on_message
    
    def _on_connect(self, client, userdata, flags, rc, properties=None):
        """Callback de conexão."""
        if rc == 0:
            self.connected = True
            print(f"[MQTT] Conectado ao broker {self.broker}:{self.port}")
        else:
            self.connected = False
            print(f"[MQTT] Falha na conexão, código: {rc}")
    
    def _on_disconnect(self, client, userdata, *args):
        """Callback de desconexão."""
        self.connected = False
        rc = args[0] if args else 0
        print(f"[MQTT] Desconectado (código: {rc})")
    
    def _on_message(self, client, userdata, msg):
        """Callback de mensagem recebida."""
        if self._on_message_callback:
            self._on_message_callback(msg.topic, msg.payload)
    
    def connect(self) -> bool:
        """Conecta ao broker MQTT."""
        try:
            self.client.connect(self.broker, self.port, 60)
            self.client.loop_start()
            
            # Aguarda conexão
            timeout = 5.0
            while not self.connected and timeout > 0:
                time.sleep(0.1)
                timeout -= 0.1
            
            return self.connected
        except Exception as e:
            print(f"[MQTT] Erro ao conectar: {e}")
            return False
    
    def disconnect(self):
        """Desconecta do broker."""
        self.client.loop_stop()
        self.client.disconnect()
        self.connected = False
    
    def publish(self, payload: str, topic: Optional[str] = None, qos: int = 0) -> bool:
        """Publica mensagem."""
        if not self.connected:
            print("[MQTT] Não conectado!")
            return False
        
        topic = topic or self.topic
        result = self.client.publish(topic, payload, qos=qos)
        return result.rc == mqtt.MQTT_ERR_SUCCESS
    
    def subscribe(self, topic: str, callback: Callable[[str, bytes], None], qos: int = 0):
        """Inscreve em um tópico."""
        self._on_message_callback = callback
        self.client.subscribe(topic, qos=qos)
        print(f"[MQTT] Inscrito em: {topic}")


# =============================================================================
# OPCUAPublisher - Publisher OPC UA PubSub
# =============================================================================

class OPCUAPublisher:
    """
    Publisher OPC UA PubSub sobre MQTT.
    Simplifica a criação e envio de mensagens.
    """
    
    def __init__(self, publisher_id: str, broker_address: str = "localhost",
                 port: int = 1883, base_topic: str = "opcua/json/data"):
        self.publisher_id = publisher_id
        self.base_topic = base_topic
        self.sequence_number = 0
        
        self.transport = MQTTTransport(
            broker_address=broker_address,
            port=port,
            client_id=f"pub-{publisher_id}",
            topic=base_topic
        )
    
    def connect(self) -> bool:
        """Conecta ao broker."""
        return self.transport.connect()
    
    def disconnect(self):
        """Desconecta do broker."""
        self.transport.disconnect()
    
    def publish(self, dataset_writer_id: int, data: Dict[str, Any],
                topic_suffix: Optional[str] = None) -> bool:
        """
        Publica dados no formato OPC UA PubSub.
        
        Args:
            dataset_writer_id: ID do DataSetWriter
            data: Dicionário {campo: valor} ou {campo: DataValue}
            topic_suffix: Sufixo opcional para o tópico
        
        Returns:
            bool: True se publicou com sucesso
        """
        self.sequence_number += 1
        
        # Cria DataSetMessage
        dsm = DataSetMessage(
            dataset_writer_id=dataset_writer_id,
            sequence_number=self.sequence_number
        )
        
        for field_name, value in data.items():
            dsm.add_value(field_name, value)
        
        # Cria NetworkMessage
        nm = NetworkMessage(publisher_id=self.publisher_id)
        nm.add_dataset_message(dsm)
        
        # Publica
        topic = self.base_topic
        if topic_suffix:
            topic = f"{self.base_topic}/{topic_suffix}"
        
        return self.transport.publish(nm.to_json(), topic=topic)
    
    def publish_raw(self, network_message: NetworkMessage,
                    topic_suffix: Optional[str] = None) -> bool:
        """Publica NetworkMessage diretamente."""
        topic = self.base_topic
        if topic_suffix:
            topic = f"{self.base_topic}/{topic_suffix}"
        
        return self.transport.publish(network_message.to_json(), topic=topic)


# =============================================================================
# OPCUASubscriber - Subscriber OPC UA PubSub
# =============================================================================

class OPCUASubscriber:
    """
    Subscriber OPC UA PubSub sobre MQTT.
    Recebe e processa mensagens no formato OPC UA Part 14.
    """
    
    def __init__(self, subscriber_id: str, broker_address: str = "localhost",
                 port: int = 1883):
        self.subscriber_id = subscriber_id
        self.broker_address = broker_address
        self.port = port
        
        self.transport = MQTTTransport(
            broker_address=broker_address,
            port=port,
            client_id=f"sub-{subscriber_id}"
        )
        
        # Callbacks do usuário
        self._on_message_callback: Optional[Callable[[NetworkMessage, str], None]] = None
        self._on_data_callback: Optional[Callable[[str, str, DataValue], None]] = None
        self._on_error_callback: Optional[Callable[[str, Exception], None]] = None
        
        # Filtros
        self._publisher_filter: Optional[str] = None
        self._writer_id_filter: Optional[int] = None
        
        # Estatísticas
        self.stats = {
            "received": 0,
            "valid": 0,
            "invalid": 0,
            "filtered": 0,
            "errors": 0
        }
        
        # Tracking de sequência por publisher
        self._last_sequence: Dict[str, int] = {}
    
    def connect(self) -> bool:
        """Conecta ao broker."""
        return self.transport.connect()
    
    def disconnect(self):
        """Desconecta do broker."""
        self.transport.disconnect()
    
    def subscribe(self, topic: str = "opcua/json/#"):
        """
        Inscreve em um tópico MQTT.
        
        Args:
            topic: Tópico MQTT (suporta wildcards # e +)
        """
        self.transport.subscribe(topic, self._handle_message)
    
    def set_filter(self, publisher_id: Optional[str] = None,
                   writer_id: Optional[int] = None):
        """
        Define filtros para mensagens.
        
        Args:
            publisher_id: Filtra por PublisherId
            writer_id: Filtra por DataSetWriterId
        """
        self._publisher_filter = publisher_id
        self._writer_id_filter = writer_id
    
    def on_message(self, callback: Callable[[NetworkMessage, str], None]):
        """
        Define callback para NetworkMessage recebida.
        
        Args:
            callback: Função(network_message, topic)
        """
        self._on_message_callback = callback
    
    def on_data(self, callback: Callable[[str, str, DataValue], None]):
        """
        Define callback para cada campo de dados recebido.
        
        Args:
            callback: Função(publisher_id, field_name, data_value)
        """
        self._on_data_callback = callback
    
    def on_error(self, callback: Callable[[str, Exception], None]):
        """
        Define callback para erros de parsing.
        
        Args:
            callback: Função(raw_payload, exception)
        """
        self._on_error_callback = callback
    
    def _handle_message(self, topic: str, payload: bytes):
        """Processa mensagem MQTT recebida."""
        self.stats["received"] += 1
        
        try:
            # Decodifica payload
            json_str = payload.decode("utf-8")
            
            # Valida JSON básico
            data = json.loads(json_str)
            
            # Valida estrutura OPC UA
            if not self._validate_structure(data):
                self.stats["invalid"] += 1
                return
            
            # Parse NetworkMessage
            network_msg = NetworkMessage.from_dict(data)
            
            # Aplica filtros
            if self._publisher_filter and network_msg.publisher_id != self._publisher_filter:
                self.stats["filtered"] += 1
                return
            
            if self._writer_id_filter:
                # Filtra DataSetMessages pelo WriterId
                network_msg.messages = [
                    m for m in network_msg.messages
                    if m.dataset_writer_id == self._writer_id_filter
                ]
                if not network_msg.messages:
                    self.stats["filtered"] += 1
                    return
            
            self.stats["valid"] += 1
            
            # Callback de mensagem completa
            if self._on_message_callback:
                self._on_message_callback(network_msg, topic)
            
            # Callback por campo de dados
            if self._on_data_callback:
                for dsm in network_msg.messages:
                    for field_name in dsm.get_fields():
                        data_value = dsm.get_value(field_name)
                        if data_value:
                            self._on_data_callback(
                                network_msg.publisher_id,
                                field_name,
                                data_value
                            )
            
            # Tracking de sequência
            for dsm in network_msg.messages:
                key = f"{network_msg.publisher_id}:{dsm.dataset_writer_id}"
                last_seq = self._last_sequence.get(key, 0)
                if dsm.sequence_number <= last_seq and last_seq > 0:
                    print(f"[WARN] Sequência fora de ordem: {dsm.sequence_number} <= {last_seq}")
                self._last_sequence[key] = dsm.sequence_number
        
        except Exception as e:
            self.stats["errors"] += 1
            if self._on_error_callback:
                self._on_error_callback(payload.decode("utf-8", errors="replace"), e)
            else:
                print(f"[ERROR] Falha ao processar mensagem: {e}")
    
    def _validate_structure(self, data: Dict) -> bool:
        """Valida estrutura básica OPC UA PubSub."""
        if not isinstance(data, dict):
            return False
        
        # MessageType é obrigatório
        msg_type = data.get("MessageType")
        if msg_type not in ["ua-data", "ua-metadata", "ua-keepalive"]:
            return False
        
        # Para ua-data, precisa de campos obrigatórios
        if msg_type == "ua-data":
            if "MessageId" not in data:
                return False
            if "PublisherId" not in data:
                return False
        
        return True
    
    def get_stats(self) -> Dict:
        """Retorna estatísticas do subscriber."""
        return self.stats.copy()
    
    def reset_stats(self):
        """Reseta estatísticas."""
        self.stats = {
            "received": 0,
            "valid": 0,
            "invalid": 0,
            "filtered": 0,
            "errors": 0
        }
    
    def loop_forever(self):
        """Mantém o subscriber rodando indefinidamente."""
        print(f"[Subscriber] {self.subscriber_id} aguardando mensagens...")
        print("[Subscriber] Pressione Ctrl+C para parar")
        try:
            while True:
                time.sleep(1)
        except KeyboardInterrupt:
            print("\n[Subscriber] Parando...")
            self.disconnect()