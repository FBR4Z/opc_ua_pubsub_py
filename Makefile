# Makefile Atualizado

# Compila o validador offline (Testa string)
test_json_validator: test_json_validator.c
	gcc -O2 -Wall -o test_json_validator test_json_validator.c

# Compila o validador ONLINE (Testa Transporte MQTT + JSON)
# Requer biblioteca open62541 instalada no sistema
subscriber: test_json_subscriber.c
	gcc -O2 -Wall -o test_json_subscriber test_json_subscriber.c -lopen62541

# Roda o validador online (Deixe rodando em um terminal)
run-validator: subscriber
	./test_json_subscriber

# Roda o publisher Python (PC)
run-python:
	python3 test_python_publisher.py

clean:
	rm -f test_json_validator test_json_subscriber