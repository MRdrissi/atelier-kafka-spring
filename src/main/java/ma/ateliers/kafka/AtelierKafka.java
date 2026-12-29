package ma.ateliers.kafka;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;
import org.springframework.kafka.config.TopicBuilder;

@SpringBootApplication
public class AtelierKafka {
    static final String TOPIC = "commandes";

    public static void main(String[] args) {
        SpringApplication.run(AtelierKafka.class, args);
    }

    @Bean
    NewTopic commandes() {
        return TopicBuilder.name(TOPIC).partitions(3).replicas(1).build();
    }
}
