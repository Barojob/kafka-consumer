package barojob.kafka_consumer.config;

import barojob.kafka_consumer.dto.NotificationMessageDto;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.CommonErrorHandler;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.serializer.JsonDeserializer;
import org.springframework.kafka.support.serializer.JsonSerializer;
import org.springframework.util.backoff.FixedBackOff;

import java.util.HashMap;
import java.util.Map;

@Configuration
@Slf4j
public class kafkaConsumerConfig {

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    @Value("${app.kafka.dlq-topic-name}")
    private String dlqTopicName;

    private Map<String, Object> consumerProps(Class<?> dtoClass) {
        Map<String, Object> props = new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "notification-group");
        //리밸런싱 전략 CooperativeStickyAssignor -> 리밸런싱할때 lazy하게
        props.put(ConsumerConfig.PARTITION_ASSIGNMENT_STRATEGY_CONFIG,
                "org.apache.kafka.clients.consumer.CooperativeStickyAssignor");
        //동기 커밋하려고 오토커밋 off
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        //일단 메시지 json이라 가정했음
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, JsonDeserializer.class);
        //보안 설정, 현재 정의된 dto만 역직렬화 가능
        props.put(JsonDeserializer.TRUSTED_PACKAGES, "barojob.kafka_consumer.dto");
        props.put(JsonDeserializer.USE_TYPE_INFO_HEADERS, false);
        props.put(JsonDeserializer.VALUE_DEFAULT_TYPE, dtoClass);

        return props;
    }

    //컨슈머 팩토리
    @Bean
    public ConsumerFactory<String, NotificationMessageDto.PushNotificationMessage> pushConsumerFactory() {
        return new DefaultKafkaConsumerFactory<>(
                consumerProps(NotificationMessageDto.PushNotificationMessage.class),
                new StringDeserializer(),
                new JsonDeserializer<>(NotificationMessageDto.PushNotificationMessage.class, false)
        );
    }

    @Bean
    public ConsumerFactory<String, NotificationMessageDto.NotificationMessage> generalConsumerFactory() {
        return new DefaultKafkaConsumerFactory<>(
                consumerProps(NotificationMessageDto.NotificationMessage.class),
                new StringDeserializer(),
                new JsonDeserializer<>(NotificationMessageDto.NotificationMessage.class, false)
        );
    }

    //리스너 컨테이너
    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, NotificationMessageDto.PushNotificationMessage> pushListenerContainerFactory() {
        ConcurrentKafkaListenerContainerFactory<String, NotificationMessageDto.PushNotificationMessage> factory = new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(pushConsumerFactory());
        //동기커밋
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.RECORD);
        factory.setCommonErrorHandler(errorHandler());
        return factory;
    }

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, NotificationMessageDto.NotificationMessage> generalListenerContainerFactory() {
        ConcurrentKafkaListenerContainerFactory<String, NotificationMessageDto.NotificationMessage> factory = new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(generalConsumerFactory());
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.RECORD);
        factory.setCommonErrorHandler(errorHandler());
        return factory;
    }

    //dlq토픽으로 보내는 역할
    @Bean
    public KafkaTemplate<String, Object> dlqKafkaTemplate() {
        Map<String, Object> props = new HashMap<>();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JsonSerializer.class);
        return new KafkaTemplate<>(new DefaultKafkaProducerFactory<>(props));
    }

    private CommonErrorHandler errorHandler() {
        var recover = new DeadLetterPublishingRecoverer(dlqKafkaTemplate(),
                (record, ex) -> new TopicPartition(dlqTopicName, record.partition()));

        return new DefaultErrorHandler(recover, new FixedBackOff(0L, 5L));
    }

}
