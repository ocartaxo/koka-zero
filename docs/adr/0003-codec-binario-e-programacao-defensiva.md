# ADR-0003: Codec Binário Próprio e Programação Defensiva

* **Status**: Aceito
* **Data**: 2026-12-03

## Contexto

O Kafka Wire Protocol evoluiu ao longo de dezenas de KIPs e combina convenções binárias heterogêneas dentro de uma mesma sessão TCP:
* Inteiros fixos em **big-endian** (`INT8`, `INT16`, `INT32`, `INT64`, `UUID` de 128 bits).
* Codificações variáveis introduzidas no **KIP-482** (*Flexible Versions*): `UNSIGNED_VARINT` (LEB128 de até 5 bytes), `VARINT` / `VARLONG` com codificação *zig-zag* (usados internamente em `Record` v2), `COMPACT_STRING`, `COMPACT_NULLABLE_STRING`, `COMPACT_BYTES`, `COMPACT_ARRAY` (onde comprimento `0` representa `null` e `N + 1` representa `N` elementos) e `TAG_BUFFER` no final de cada estrutura.
* Assimetrias históricas de cabeçalho: `RequestHeader v2` usa `NULLABLE_STRING` legado (`INT16` prefixado) para `client_id` seguido de `TAG_BUFFER`, enquanto `ApiVersionsResponse` (mesmo nas versões flexíveis `v3–v4`, conforme **KIP-511**) exige `ResponseHeader v0` (sem `TAG_BUFFER`) e fallback de corpo `v0` quando a versão solicitada não é suportada.

Além disso, um codec binário exposto diretamente na rede é vetor clássico de ataques de negação de serviço (*Out-Of-Memory* por tamanho de frame ou comprimento de `COMPACT_ARRAY` forjado, loops infinitos em varints malformados ou `IndexOutOfBoundsException` não tratada).

## Decisão

Implementamos um codec próprio, determinístico e sem dependências externas no pacote `br.com.ocartaxo.kokazero.protocol`:

1. **`BinaryReader` sobre fatias (`offset` + `limit`) sem cópia intermediária**:
   * Lê todos os primitivos big-endian e tipos compactos mantendo cursor interno verificável via `remaining` e `requireAvailable(byteCount)`.
   * Qualquer truncamento, varint com mais de 5 bytes (ou 10 bytes em `VARLONG`), booleano inválido ou comprimento negativo dispara `ProtocolDecodeException` tipada.
   * **Defesa pré-alocação em coleções e strings**: `readCompactArray(minElementBytes)` e `readCompactNullableArray(minElementBytes)` validam `count.toLong() * minElementBytes <= remaining` **antes** de instanciar `ArrayList(count)`, impedindo que um varint malicioso de 5 bytes force a alocação de gigabytes na heap a partir de um pacote de poucos bytes.
2. **`BinaryWriter` expansível com framing exato `writeSizePrefixed`**:
   * Escreve primitivos, varints, UUIDs e buffers compactos em buffer contíguo com crescimento geométrico controlado.
   * `writeSizePrefixed { ... }` reserva os 4 bytes de `message_size`, serializa cabeçalho e corpo no mesmo buffer sem alocar um segundo array para o corpo, e preenche o tamanho exato calculado por diferença de offset.
3. **Modelagem explícita de cabeçalhos e negociação KIP-511**:
   * `RequestHeader.readV1` / `readV2` e `ResponseHeader` (`sealed interface` com `V0` e `V1`) encapsulam as diferenças entre versões legadas e flexíveis.
   * `ApiHandler.usesFlexibleRequestHeader` e `handlesUnsupportedVersionsDirectly` permitem que `RequestRouter` delegue versões desconhecidas de `ApiVersions` ao `ApiVersionsApi` (retornando `UNSUPPORTED_VERSION = 35` em corpo `v0`) e rejeite versões não suportadas das demais APIs de forma uniforme.
4. **Validação de frame na borda TCP e integridade `CRC32C` em hardware**:
   * `KafkaServer` valida `messageSize in MIN_REQUEST_FRAME_BYTES..config.maxRequestBytes` (`10..1_048_576` por padrão) antes de alocar o `ByteArray` do frame.
   * `Crc32c` utiliza `java.util.zip.CRC32C` nativo da JDK 21 (acelerado por instruções SSE4.2/ARMv8 CRC em hardware) para validar e recalcular checksums Castagnoli de `RecordBatch` v2.

## Alternativas Consideradas

* **Importar `kafka-clients` oficial da Apache para reutilizar classes de protocolo**: descartado porque violaria a proposta de construir uma réplica autônoma do zero e traria centenas de classes transitivas acopladas ao runtime interno do Kafka.
* **Gerador de código customizado a partir dos JSONs do Kafka**: descartado como *overengineering* para o conjunto enxuto de 6 APIs suportadas; os codecs manuais em Kotlin com lambdas receptoras (`writeCompactArray(items) { ... }`) ficaram concisos, legíveis e fáceis de auditar.
* **Uso de `java.nio.ByteBuffer` puro exposto aos handlers**: descartado porque `ByteBuffer` não possui suporte nativo a `UNSIGNED_VARINT`, `COMPACT_STRING` ou `TAG_BUFFER` e expõe estado mutável (`flip`/`position`/`limit`) propenso a erros.

## Consequências

### Positivas
* **Superfície de ataque reduzida**: frames gigantes ou comprimentos de array falsificados falham imediatamente com custo $O(1)$ de memória e encerram apenas a conexão infratora (contabilizada em `protocolErrors`).
* **Fidelidade total ao protocolo**: nuances reais do protocolo (como `throttle_time_ms` posicionado *após* `responses` em `ProduceResponse v9–v11` e omissão de `replica_id` inline em `FetchRequest v15–v16` via KIP-903) são tratadas explicitamente e cobertas em `BinaryCodecTest`, `HeadersAndEnumsTest` e nos testes de API.

### Negativas / Trade-offs
* **Manutenção manual ao adicionar novas versões de API**: suportar versões futuras do protocolo exige atualizar manualmente o parsing/encoding do handler correspondente com base na especificação oficial do Kafka.
