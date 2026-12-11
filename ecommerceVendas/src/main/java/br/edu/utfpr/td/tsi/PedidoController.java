package br.edu.utfpr.td.tsi;

import tools.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import software.amazon.awssdk.auth.credentials.ProfileCredentialsProvider;
import software.amazon.awssdk.core.exception.SdkClientException;
import software.amazon.awssdk.core.exception.SdkServiceException;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sqs.model.*;

@RestController
@RequestMapping("/pedidos")
public class PedidoController {

    private static Logger logger = LoggerFactory.getLogger(PedidoController.class);

    private static final String FILA = "pedidos-novos";

    private final ObjectMapper objectMapper = new ObjectMapper();

    private ProfileCredentialsProvider provider = ProfileCredentialsProvider.builder().build();

    @PostMapping
    public ResponseEntity<String> receberPedido(@RequestBody Pedido pedido) {
        logger.debug("Dados recebidos: " + pedido);

        if (pedido.getCodigo() <= 0) {
            logger.warn("Pedido recusado: codigo inválido");
            return ResponseEntity.badRequest().body("Codigo inválido");
        }
        if (pedido.getProduto() == null || pedido.getProduto().isBlank()) {
            logger.warn("Pedido " + pedido.getCodigo() + " recusado: produto não informado");
            return ResponseEntity.badRequest().body("Produto não informado");
        }
        if (pedido.getQuantidade() <= 0) {
            logger.warn("Pedido " + pedido.getCodigo() + " recusado: quantidade inválida");
            return ResponseEntity.badRequest().body("Quantidade inválida");
        }
        if (pedido.getValor() <= 0) {
            logger.warn("Pedido " + pedido.getCodigo() + " recusado: valor inválido");
            return ResponseEntity.badRequest().body("Valor inválido");
        }

        pedido.setStatus("CRIADO");
        String mensagem = objectMapper.writeValueAsString(pedido);
        logger.debug("Mensagem JSON: " + mensagem);

        try (
                SqsClient sqsClient = SqsClient.builder().credentialsProvider(provider).region(Region.US_EAST_1).build();
        ) {
            GetQueueUrlRequest urlRequest = GetQueueUrlRequest.builder()
                    .queueName(FILA)
                    .build();
            GetQueueUrlResponse urlResponse = sqsClient.getQueueUrl(urlRequest);
            String urlFila = urlResponse.queueUrl();
            logger.debug("URL da fila: " + urlFila);

            SendMessageRequest request = SendMessageRequest.builder()
                    .queueUrl(urlFila)
                    .messageBody(mensagem)
                    .build();
            SendMessageResponse response = sqsClient.sendMessage(request);

            logger.info("Pedido " + pedido.getCodigo() + " enviado para a fila " + FILA
                    + ". Message ID: " + response.messageId());
            return ResponseEntity.ok("Pedido " + pedido.getCodigo() + " criado. Message ID: " + response.messageId());

        } catch (SqsException e) {
            logger.error("Erro ao enviar o pedido para a fila. Erro: " + e.awsErrorDetails().errorMessage());

        } catch (SdkClientException e) {
            logger.error("Erro no cliente SQS. Erro: " + e.getMessage());

        } catch (SdkServiceException e) {
            logger.error("Erro no servidor SQS. Erro: " + e.getMessage());
        }

        return ResponseEntity.internalServerError().body("Erro ao enviar o pedido para a fila");
    }

}