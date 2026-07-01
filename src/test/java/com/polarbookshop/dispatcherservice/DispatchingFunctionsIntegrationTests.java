package com.polarbookshop.dispatcherservice;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.cloud.function.context.FunctionCatalog;
import org.springframework.cloud.function.context.test.FunctionalSpringBootTest;
import org.springframework.messaging.Message;
import reactor.core.publisher.Flux;
import reactor.test.StepVerifier;
import tools.jackson.databind.ObjectMapper;

import java.util.function.Function;

@FunctionalSpringBootTest
public class DispatchingFunctionsIntegrationTests {

    @Autowired
    private FunctionCatalog catalog;

    private final ObjectMapper objectMapper = new ObjectMapper();

    @Test
    void packAndLabelOrder() {
        Function<Flux<OrderAcceptedMessage>, Flux<?>> packAndLabel = catalog.lookup(
                Function.class, "pack|label");
        long orderId = 121;
        /// StepVerifier.create(packAndLabel.apply(new OrderAcceptedMessage(orderId)))
        //      .expectNextMatches(dispatchedOrder -> dispatchedOrder.equals(new OrderDispatchedMessage(orderId)))
        //        .verifyComplete();
        StepVerifier.create(packAndLabel.apply(Flux.just(new OrderAcceptedMessage(orderId))))
                .expectNextMatches(result -> {
                    try {
                        // handle both cases - wrapped(generic message) and unwrapped(plain java object)
                        if (result instanceof Message<?> message) {
                            byte[] payload = (byte[]) message.getPayload();
                            OrderDispatchedMessage dispatchedMessage = objectMapper
                                    .readValue(payload, OrderDispatchedMessage.class);
                            return dispatchedMessage.equals(new OrderDispatchedMessage(orderId));
                        }
                        // plain object case (no binder interference)
                        return result.equals(new OrderDispatchedMessage(orderId));
                    } catch (Exception e) {
                        return false;
                    }
                })
                .verifyComplete();
    }

}
