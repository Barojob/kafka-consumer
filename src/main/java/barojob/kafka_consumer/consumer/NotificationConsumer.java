package barojob.kafka_consumer.consumer;

import barojob.kafka_consumer.dto.NotificationMessageDto;
import barojob.kafka_consumer.service.NotificationService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;

@Slf4j
@Component
@RequiredArgsConstructor
public class NotificationConsumer {

    private final NotificationService notificationService;

    @KafkaListener(
            topics = "app-push",
            containerFactory = "pushListenerContainerFactory"
    )
    public void consumeAppPush(NotificationMessageDto.PushNotificationMessage message) {
        notificationService.processNotification("app-push", message.getSnowflakeId(), message);
    }

    @KafkaListener(
            topics = {"sms", "kakao"},
            containerFactory = "generalListenerContainerFactory"
    )
    public void consumeGeneral(NotificationMessageDto.NotificationMessage message, @Header(KafkaHeaders.RECEIVED_TOPIC) String topic) {
        notificationService.processNotification(topic, message.getSnowflakeId(), message);
    }
}
