package ma.ateliers.kafka;

import java.util.concurrent.CompletableFuture;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

@Service
class Producteur {
    private static final Logger log = LoggerFactory.getLogger(Producteur.class);
    private final KafkaTemplate<String, Commande> kafka;

    Producteur(KafkaTemplate<String, Commande> kafka) {
        this.kafka = kafka;
    }

    record Accuse(String id, int partition, long offset) {}

    CompletableFuture<Accuse> publier(Commande commande) {
        return kafka.send(AtelierKafka.TOPIC, commande.id(), commande)
                .thenApply(resultat -> {
                    var meta = resultat.getRecordMetadata();
                    var accuse = new Accuse(commande.id(), meta.partition(), meta.offset());
                    log.info("Commande envoyée {}", accuse);
                    return accuse;
                });
    }
}
