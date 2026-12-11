package br.edu.utfpr.td.tsi;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;
import software.amazon.awssdk.auth.credentials.ProfileCredentialsProvider;
import software.amazon.awssdk.core.exception.SdkClientException;
import software.amazon.awssdk.core.exception.SdkServiceException;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sqs.model.*;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.ObjectMapper;

import java.util.List;

@Component
public class SistemaLogistica implements SmartLifecycle, Runnable {

    private static Logger logger = LoggerFactory.getLogger(SistemaLogistica.class);

    private static final String FILA_APROVADOS = "pedidos-aprovados";

    private static final int TEMPO_ESPERA = 20;

    private final ObjectMapper objectMapper = new ObjectMapper();
    private ProfileCredentialsProvider provider = ProfileCredentialsProvider.builder().build();

    private boolean running = false;
    private Thread thread;

    @Override
    public void start() {
        this.running = true;
        this.thread = new Thread(this);
        this.thread.start();
        logger.info("Sistema de Logística iniciado");
    }

    @Override
    public void stop() {
        this.running = false;
        logger.info("Sistema de Logística encerrado");
    }

    @Override
    public boolean isRunning() {
        return this.running;
    }

    @Override
    public int getPhase() {
        return Integer.MAX_VALUE;
    }

    @Override
    public void run() {
        try (
                SqsClient sqsClient = SqsClient.builder().credentialsProvider(provider).region(Region.US_EAST_1).build();
        ) {
            String urlAprovados = buscarUrlFila(sqsClient, FILA_APROVADOS);
            logger.debug("URL da fila " + FILA_APROVADOS + ": " + urlAprovados);

            while (this.running) {
                try {
                    ReceiveMessageRequest request = ReceiveMessageRequest.builder()
                            .queueUrl(urlAprovados)
                            .maxNumberOfMessages(10)
                            .visibilityTimeout(30)
                            .waitTimeSeconds(TEMPO_ESPERA)
                            .build();

                    logger.debug("Aguardando mensagens na fila " + FILA_APROVADOS + " (até " + TEMPO_ESPERA + " segundos)");
                    ReceiveMessageResponse response = sqsClient.receiveMessage(request);
                    List<Message> messages = response.messages();

                    if (messages.isEmpty()) {
                        logger.debug("Nenhuma mensagem nova na fila " + FILA_APROVADOS);
                    } else {
                        for (Message msg : messages) {
                            processarMensagem(sqsClient, msg, urlAprovados);
                        }
                    }

                } catch (SqsException e) {
                    logger.error("Erro ao ler a fila " + FILA_APROVADOS + ". Erro: " + e.awsErrorDetails().errorMessage());
                    esperar();

                } catch (SdkClientException e) {
                    logger.error("Erro no cliente SQS. Erro: " + e.getMessage());
                    esperar();

                } catch (SdkServiceException e) {
                    logger.error("Erro no servidor SQS. Erro: " + e.getMessage());
                    esperar();
                }
            }

        } catch (SqsException e) {
            logger.error("Nao foi possivel encontrar a fila. Erro: " + e.awsErrorDetails().errorMessage());

        } catch (SdkClientException e) {
            logger.error("Erro no cliente SQS. Erro: " + e.getMessage());

        } catch (SdkServiceException e) {
            logger.error("Erro no servidor SQS. Erro: " + e.getMessage());
        }
    }

    private void processarMensagem(SqsClient sqsClient, Message msg, String urlAprovados) {
        logger.info("Mensagem recebida. Message ID: " + msg.messageId());
        logger.debug("Message Body: " + msg.body());

        Pedido pedido;
        try {
            pedido = objectMapper.readValue(msg.body(), Pedido.class);
        } catch (JacksonException e) {
            logger.error("Mensagem " + msg.messageId() + " nao e um pedido valido. Erro: " + e.getMessage());
            return;
        }

        if (!"APROVADO".equals(pedido.getStatus())) {
            logger.warn("Pedido " + pedido.getCodigo() + " com status inesperado: " + pedido.getStatus());
            return;
        }

        logger.info("SAIDA CONFIRMADA - Pedido " + pedido.getCodigo() + ": " + pedido.getQuantidade()
                + " x " + pedido.getProduto() + " (valor: " + pedido.getValor() + ") preparado para envio");

        deleteMessage(sqsClient, msg, urlAprovados);
    }

    private void deleteMessage(SqsClient sqsClient, Message message, String urlFila) {
        String receiptHandle = message.receiptHandle();
        DeleteMessageRequest request = DeleteMessageRequest.builder()
                .queueUrl(urlFila)
                .receiptHandle(receiptHandle)
                .build();
        try {
            sqsClient.deleteMessage(request);
            logger.info("Message ID: " + message.messageId() + "\t Mensagem apagada com sucesso da fila " + FILA_APROVADOS);

        } catch (SqsException e) {
            logger.error("Nao foi possível deletar a mensagem da fila. Erro: " + e.awsErrorDetails().errorMessage());

        } catch (SdkClientException e) {
            logger.error("Erro no cliente. Erro: " + e.getMessage());

        } catch (SdkServiceException e) {
            logger.error("Erro no servidor. Erro: " + e.getMessage());
        }
    }

    private String buscarUrlFila(SqsClient sqsClient, String nomeFila) {
        GetQueueUrlRequest request = GetQueueUrlRequest.builder()
                .queueName(nomeFila)
                .build();
        GetQueueUrlResponse response = sqsClient.getQueueUrl(request);
        return response.queueUrl();
    }

    private void esperar() {
        try {
            Thread.sleep(5000);
        } catch (InterruptedException e) {
            logger.warn("Espera interrompida");
        }
    }

}