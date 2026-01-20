import json
import uuid
import time
from datetime import datetime, timezone
from dataclasses import dataclass, field, asdict
from typing import Any, Dict, List, Optional
from enum import IntEnum
import paho.mqtt.client as mqtt

# --- Constantes e Enums ---
class StatusCode(IntEnum):
    Good = 0x00000000
    Bad = 0x80000000

# --- Classes de Dados (Part 14) ---
@dataclass
class DataValue:
    value: Any = None
    status_code: StatusCode = StatusCode.Good
    source_timestamp: Optional[datetime] = None
    
    def __post_init__(self):
        if self.source_timestamp is None:
            self.source_timestamp = datetime.now(timezone.utc)
    
    def to_json(self) -> Dict:
        result = {}
        if self.value is not None:
            result["Value"] = self.value
        if self.status_code != StatusCode.Good:
            result["StatusCode"] = {"Code": self.status_code}
        if self.source_timestamp:
            result["SourceTimestamp"] = self.source_timestamp.isoformat()
        return result

@dataclass
class DataSetMessage:
    dataset_writer_id: int
    sequence_number: int
    payload: Dict[str, Any]
    
    def to_json(self) -> Dict:
        # Converte payloads que sejam DataValue
        processed_payload = {}
        for k, v in self.payload.items():
            if hasattr(v, 'to_json'):
                processed_payload[k] = v.to_json()
            else:
                processed_payload[k] = v
                
        return {
            "DataSetWriterId": self.dataset_writer_id,
            "SequenceNumber": self.sequence_number,
            "Payload": processed_payload
        }

@dataclass
class NetworkMessage:
    publisher_id: str
    messages: List[DataSetMessage] = field(default_factory=list)
    message_id: Optional[str] = None
    message_type: str = "ua-data"
    
    def __post_init__(self):
        if self.message_id is None:
            self.message_id = str(uuid.uuid4())
    
    def to_json(self) -> str:
        obj = {
            "MessageId": self.message_id,
            "MessageType": self.message_type,
            "PublisherId": self.publisher_id,
            "Messages": [m.to_json() for m in self.messages]
        }
        return json.dumps(obj)

# --- Camada de Transporte ---
class MQTTTransport:
    def __init__(self, broker_address="localhost", port=1883, topic="opcua/json/data"):
        # API v2 para evitar DeprecationWarning
        self.client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, protocol=mqtt.MQTTv311)
        self.broker = broker_address
        self.port = port
        self.topic = topic

    def connect(self):
        print(f"🔌 Conectando lib ao broker {self.broker}...")
        try:
            self.client.connect(self.broker, self.port, 60)
            self.client.loop_start()
            print(" Lib conectada!")
        except Exception as e:
            print(f" Erro na lib: {e}")
            raise e
    
    def publish(self, message: str):
        self.client.publish(self.topic, message)