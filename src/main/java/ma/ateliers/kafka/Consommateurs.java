package ma.ateliers.kafka;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
class Consommateurs {
    private static final Logger log = LoggerFactory.getLogger(Consommateurs.class);

    @KafkaListener(id = "stock-1", topics = AtelierKafka.TOPIC, groupId = "stock-group")
    void premierStock(ConsumerRecord<String, Commande> message) {
        journaliser("stock-1", message);
    }

    @KafkaListener(id = "stock-2", topics = AtelierKafka.TOPIC, groupId = "stock-group")
    void secondStock(ConsumerRecord<String, Commande> message) {
        journaliser("stock-2", message);
    }

    @KafkaListener(id = "mail", topics = AtelierKafka.TOPIC, groupId = "mail-group")
    void mail(ConsumerRecord<String, Commande> message) {
        journaliser("mail", message);
    }

    private void journaliser(String service, ConsumerRecord<String, Commande> message) {
        Commande commande = message.value();
        log.info("[{}] id={} partition={} offset={} produit={} quantité={}",
                service, message.key(), message.partition(), message.offset(),
                commande.produit(), commande.quantite());
    }
}
