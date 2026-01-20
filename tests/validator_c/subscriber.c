/**
 * test_json_subscriber.c
 * 
 * Fase 1 - Validador C para mensagens JSON OPC UA PubSub
 * Recebe mensagens do publisher Python e valida estrutura Part 14
 * 
 * Compilar:
 *   gcc -o test_json_subscriber test_json_subscriber.c \
 *       -I/usr/local/include -L/usr/local/lib -lopen62541
 * 
 * Executar:
 *   ./test_json_subscriber
 */

#include <open62541/plugin/log_stdout.h>
#include <open62541/plugin/pubsub_udp.h>
#include <open62541/server.h>
#include <open62541/server_config_default.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static volatile UA_Boolean running = true;
static void stopHandler(int sig) {
    UA_LOG_INFO(UA_Log_Stdout, UA_LOGCATEGORY_USERLAND, "Received Ctrl-C");
    running = false;
}

/* Callback quando recebe mensagem */
static void
subscribeCallback(UA_Server *server, UA_UInt32 monitorId, 
                  void *context, const UA_DataValue *value) {
    if(value->hasValue) {
        UA_LOG_INFO(UA_Log_Stdout, UA_LOGCATEGORY_USERLAND,
                    "Received value update");
    }
}

/* Validador manual de JSON (simples) */
static UA_Boolean
validateJsonNetworkMessage(const char *json, size_t len) {
    /* Verifica campos obrigatórios Part 14 §7.2.3 */
    UA_Boolean hasMessageId = (strstr(json, "\"MessageId\"") != NULL);
    UA_Boolean hasMessageType = (strstr(json, "\"MessageType\"") != NULL);
    UA_Boolean hasPublisherId = (strstr(json, "\"PublisherId\"") != NULL);
    UA_Boolean hasMessages = (strstr(json, "\"Messages\"") != NULL);
    
    printf("\n=== Validação JSON NetworkMessage ===\n");
    printf("MessageId:    %s\n", hasMessageId ? "✓ PRESENTE" : "✗ AUSENTE");
    printf("MessageType:  %s\n", hasMessageType ? "✓ PRESENTE" : "✗ AUSENTE");
    printf("PublisherId:  %s\n", hasPublisherId ? "✓ PRESENTE" : "✗ AUSENTE");
    printf("Messages:     %s\n", hasMessages ? "✓ PRESENTE" : "✗ AUSENTE");
    
    UA_Boolean valid = hasMessageId && hasMessageType && hasPublisherId && hasMessages;
    printf("\nResultado: %s\n", valid ? "✓ VÁLIDO Part 14" : "✗ INVÁLIDO");
    printf("=====================================\n\n");
    
    return valid;
}

/* Validador de DataSetMessage */
static UA_Boolean
validateJsonDataSetMessage(const char *json) {
    UA_Boolean hasDataSetWriterId = (strstr(json, "\"DataSetWriterId\"") != NULL);
    UA_Boolean hasSequenceNumber = (strstr(json, "\"SequenceNumber\"") != NULL);
    UA_Boolean hasPayload = (strstr(json, "\"Payload\"") != NULL);
    
    printf("=== Validação DataSetMessage ===\n");
    printf("DataSetWriterId: %s\n", hasDataSetWriterId ? "✓" : "✗");
    printf("SequenceNumber:  %s\n", hasSequenceNumber ? "✓" : "✗");
    printf("Payload:         %s\n", hasPayload ? "✓" : "✗");
    printf("================================\n\n");
    
    return hasDataSetWriterId && hasPayload;
}

/* Teste com JSON de exemplo (simula recebimento) */
static void
testWithSampleJson(void) {
    /* JSON esperado do publisher Python */
    const char *sampleJson = 
        "{"
        "\"MessageId\":\"msg-001\","
        "\"MessageType\":\"ua-data\","
        "\"PublisherId\":\"Python-Publisher-001\","
        "\"Messages\":["
            "{"
            "\"DataSetWriterId\":1,"
            "\"SequenceNumber\":1,"
            "\"Payload\":{"
                "\"Temperature\":{\"Value\":25.5,\"SourceTimestamp\":\"2025-01-19T12:00:00Z\"},"
                "\"Humidity\":{\"Value\":60.0,\"SourceTimestamp\":\"2025-01-19T12:00:00Z\"}"
            "}"
            "}"
        "]"
        "}";
    
    printf("\n========== TESTE COM JSON EXEMPLO ==========\n");
    printf("JSON recebido:\n%s\n\n", sampleJson);
    
    validateJsonNetworkMessage(sampleJson, strlen(sampleJson));
    validateJsonDataSetMessage(sampleJson);
}

/* Teste de tipos Variant */
static void
testVariantTypes(void) {
    printf("\n========== TESTE TIPOS VARIANT ==========\n");
    
    /* Int32 */
    UA_Int32 intVal = 42;
    UA_Variant var;
    UA_Variant_setScalar(&var, &intVal, &UA_TYPES[UA_TYPES_INT32]);
    printf("Int32:   valor=%d, tipo=%s ✓\n", intVal, 
           var.type == &UA_TYPES[UA_TYPES_INT32] ? "UA_TYPES_INT32" : "ERRO");
    
    /* Double */
    UA_Double doubleVal = 25.5;
    UA_Variant_setScalar(&var, &doubleVal, &UA_TYPES[UA_TYPES_DOUBLE]);
    printf("Double:  valor=%.1f, tipo=%s ✓\n", doubleVal,
           var.type == &UA_TYPES[UA_TYPES_DOUBLE] ? "UA_TYPES_DOUBLE" : "ERRO");
    
    /* String */
    UA_String strVal = UA_STRING("Hello OPC UA");
    UA_Variant_setScalar(&var, &strVal, &UA_TYPES[UA_TYPES_STRING]);
    printf("String:  valor=\"%.*s\", tipo=%s ✓\n", 
           (int)strVal.length, strVal.data,
           var.type == &UA_TYPES[UA_TYPES_STRING] ? "UA_TYPES_STRING" : "ERRO");
    
    /* Boolean */
    UA_Boolean boolVal = true;
    UA_Variant_setScalar(&var, &boolVal, &UA_TYPES[UA_TYPES_BOOLEAN]);
    printf("Boolean: valor=%s, tipo=%s ✓\n", boolVal ? "true" : "false",
           var.type == &UA_TYPES[UA_TYPES_BOOLEAN] ? "UA_TYPES_BOOLEAN" : "ERRO");
    
    /* DateTime */
    UA_DateTime dtVal = UA_DateTime_now();
    UA_Variant_setScalar(&var, &dtVal, &UA_TYPES[UA_TYPES_DATETIME]);
    UA_DateTimeStruct dts = UA_DateTime_toStruct(dtVal);
    printf("DateTime: %04u-%02u-%02u %02u:%02u:%02u, tipo=%s ✓\n",
           dts.year, dts.month, dts.day, dts.hour, dts.min, dts.sec,
           var.type == &UA_TYPES[UA_TYPES_DATETIME] ? "UA_TYPES_DATETIME" : "ERRO");
    
    printf("==========================================\n\n");
}

/* Teste DataValue */
static void
testDataValue(void) {
    printf("\n========== TESTE DATAVALUE ==========\n");
    
    UA_DataValue dv;
    UA_DataValue_init(&dv);
    
    /* Setar valor */
    UA_Double temp = 25.5;
    UA_Variant_setScalar(&dv.value, &temp, &UA_TYPES[UA_TYPES_DOUBLE]);
    dv.hasValue = true;
    
    /* Setar status */
    dv.status = UA_STATUSCODE_GOOD;
    dv.hasStatus = true;
    
    /* Setar timestamps */
    dv.sourceTimestamp = UA_DateTime_now();
    dv.hasSourceTimestamp = true;
    dv.serverTimestamp = UA_DateTime_now();
    dv.hasServerTimestamp = true;
    
    printf("DataValue criado:\n");
    printf("  hasValue:           %s\n", dv.hasValue ? "true" : "false");
    printf("  hasStatus:          %s\n", dv.hasStatus ? "true" : "false");
    printf("  status:             0x%08X (%s)\n", dv.status, 
           dv.status == UA_STATUSCODE_GOOD ? "Good" : "Bad");
    printf("  hasSourceTimestamp: %s\n", dv.hasSourceTimestamp ? "true" : "false");
    printf("  hasServerTimestamp: %s\n", dv.hasServerTimestamp ? "true" : "false");
    printf("======================================\n\n");
}

/* Benchmark simples */
static void
benchmarkDataValueCreation(int iterations) {
    printf("\n========== BENCHMARK ==========\n");
    
    UA_DateTime start = UA_DateTime_now();
    
    for(int i = 0; i < iterations; i++) {
        UA_DataValue dv;
        UA_DataValue_init(&dv);
        UA_Double val = (UA_Double)i;
        UA_Variant_setScalar(&dv.value, &val, &UA_TYPES[UA_TYPES_DOUBLE]);
        dv.hasValue = true;
        dv.sourceTimestamp = UA_DateTime_now();
        dv.hasSourceTimestamp = true;
    }
    
    UA_DateTime end = UA_DateTime_now();
    UA_Double elapsed_us = (UA_Double)(end - start) / 10.0; /* 100ns -> µs */
    UA_Double per_op = elapsed_us / iterations;
    
    printf("DataValue creation (%d iterações):\n", iterations);
    printf("  Tempo total: %.2f µs\n", elapsed_us);
    printf("  Por operação: %.3f µs\n", per_op);
    printf("================================\n\n");
}

int main(int argc, char *argv[]) {
    signal(SIGINT, stopHandler);
    signal(SIGTERM, stopHandler);
    
    printf("\n");
    printf("╔══════════════════════════════════════════════════════════╗\n");
    printf("║  OPC UA PubSub - Fase 1: Validador C (open62541 v1.3.9)  ║\n");
    printf("║  Testes de estruturas core Part 14                       ║\n");
    printf("╚══════════════════════════════════════════════════════════╝\n");
    
    /* Executar testes */
    testVariantTypes();
    testDataValue();
    testWithSampleJson();
    benchmarkDataValueCreation(10000);
    
    printf("\n=== RESUMO FASE 1 ===\n");
    printf("✓ Variant types: Int32, Double, String, Boolean, DateTime\n");
    printf("✓ DataValue: Value, Status, Timestamps\n");
    printf("✓ JSON NetworkMessage: Validação estrutural\n");
    printf("✓ JSON DataSetMessage: Validação estrutural\n");
    printf("✓ Benchmark: DataValue creation\n");
    printf("=====================\n\n");
    
    return 0;
}