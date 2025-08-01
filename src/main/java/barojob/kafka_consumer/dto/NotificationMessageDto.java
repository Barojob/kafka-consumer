package barojob.kafka_consumer.dto;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

public class NotificationMessageDto {

    public enum PushNotificationStatus {
        SENT, READ, NOT_SENT
    }

    public enum NotificationStatus {
        READ, NOT_READ
    }

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    @Builder
    static public class PushNotificationMessage {
        private String snowflakeId;
        private int retryCount;
        private String lastSentAt;
        private PushNotificationStatus status;
    }

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    @Builder
    static public class NotificationMessage {
        private String snowflakeId;
        private String sentBy;
        private String etc;
        private NotificationStatus status;
    }
}
