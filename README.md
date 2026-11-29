# Kafka Learning

Projeto educacional desenvolvido em Java com Spring Boot para demonstrar a integração entre uma API REST e Apache Kafka.

## Visão geral

O projeto recebe mensagens por meio de uma API HTTP, publica-as em um tópico Kafka e as consome automaticamente em outro componente da aplicação.

O fluxo implementado é:

1. O cliente envia uma mensagem para o endpoint `POST /api/messages`.
2. `MessageProducer` publica a chave e o valor no tópico `messages`.
3. `MessageConsumer` recebe a mensagem por meio de `@KafkaListener`.
4. Os dados da mensagem e do registro são exibidos no console.

O tópico `messages` é criado automaticamente com 3 partições e 3 réplicas.

## Tecnologias

- Java 25
- Spring Boot 4.2
- Spring Web MVC
- Spring for Apache Kafka
- Spring Boot Actuator
- Apache Kafka
- Maven

## Pré-requisitos

- JDK 25
- Apache Kafka acessível nos endereços configurados
- Maven, opcionalmente por meio do Maven Wrapper incluído no projeto

A aplicação espera os brokers Kafka em:

- `localhost:9092`
- `localhost:9093`
- `localhost:9094`

Esses endereços podem ser alterados em `kafkalab/src/main/resources/application.yml`.

## Executando o projeto

Na raiz do diretório `kafkalab`, execute:

```bash
./mvnw spring-boot:run
```

No Windows:

```powershell
mvnw.cmd spring-boot:run
```

A API inicia na porta `8080`.

## Publicando uma mensagem

Envie uma requisição para o endpoint de mensagens:

```bash
curl --request POST \
  --header "Content-Type: application/json" \
  --data '{"key":"usuario-1","message":"Olá, Kafka!"}' \
  http://localhost:8080/api/messages
```

Corpo da requisição:

```json
{
  "key": "usuario-1",
  "message": "Olá, Kafka!"
}
```

Uma publicação bem-sucedida retorna HTTP `202 Accepted` e informa o tópico, a partição e o offset do registro. Caso ocorra uma falha no envio, a API retorna HTTP `500 Internal Server Error`.

O consumidor imprime no console o tópico, a partição, o offset, a chave e o valor da mensagem recebida.

## Configuração

As principais configurações estão em `kafkalab/src/main/resources/application.yml`.

| Propriedade | Valor padrão | Descrição |
|---|---:|---|
| `server.port` | `8080` | Porta da API |
| `app.kafka.topics.messages` | `messages` | Nome do tópico |
| `spring.kafka.bootstrap-servers` | `localhost:9092-9094` | Brokers Kafka |
| `spring.kafka.consumer.group-id` | `messages-consumer-group` | Grupo do consumidor |
| `spring.kafka.consumer.auto-offset-reset` | `earliest` | Offset inicial para novos consumidores |

## Actuator

Os endpoints de monitoramento disponíveis são:

- `http://localhost:8080/actuator/health`
- `http://localhost:8080/actuator/info`

## Executando os testes

Na raiz do diretório `kafkalab`, execute:

```bash
./mvnw test
```
