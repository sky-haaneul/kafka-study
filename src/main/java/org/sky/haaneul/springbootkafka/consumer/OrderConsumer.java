package org.sky.haaneul.springbootkafka.consumer;

import lombok.extern.slf4j.Slf4j;
import org.sky.haaneul.springbootkafka.model.OrderEvent;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Service;

@Service
@Slf4j
public class OrderConsumer {
    @KafkaListener(topics = "orders", groupId = "order-group")
    public void listne(@Payload OrderEvent order,
                       @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
                       @Header(KafkaHeaders.OFFSET) long offset) {

        // DeadLetterConsumer를 사용하기 위해 try-catch 제거
        log.info("Received order: {}, partition: {}, offset: {}",
                order.getOrderId(), partition, offset);
        processOrder(order);

//        try {
//            log.info("Received order: {}, partition: {}, offset: {}",
//                    order.getOrderId(), partition, offset);
//            processOrder(order);
//        } catch (Exception e) {
//            log.error("Error processing order: {}", order.getOrderId(), e);
//            handleError(order, e);
//        }

    }

    protected void processOrder(OrderEvent order) {
        // 주문 처리 로직
        log.info("Processing order: {}", order.getOrderId());

    }

    private void handleError(OrderEvent order, Exception e) {
        // 에러 처리 로직
    }

}
