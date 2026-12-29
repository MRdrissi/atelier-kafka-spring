package ma.ateliers.kafka;

import java.util.ArrayList;
import java.util.HashSet;
import java.time.Duration;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.web.client.RestClient;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ExtendWith(OutputCaptureExtension.class)
class GroupesIT {
    @Value("${local.server.port}")
    int port;

    @Test
    void repartitLeStockEtDiffuseAuGroupeMail(CapturedOutput sortie) {
        var api = RestClient.create("http://localhost:" + port);
        var recus = new ArrayList<Producteur.Accuse>();
        var partitions = new HashSet<Integer>();
        String serie = UUID.randomUUID().toString();

        for (int i = 1; i <= 60 && partitions.size() < 3; i++) {
            var accuse = publier(api, serie + "-" + i);
            recus.add(accuse);
            partitions.add(accuse.partition());
        }
        assertThat(partitions).containsExactlyInAnyOrder(0, 1, 2);
        var premier = recus.get(0);
        var suivant = publier(api, premier.id());
        assertThat(suivant.partition()).isEqualTo(premier.partition());
        assertThat(suivant.offset()).isGreaterThan(premier.offset());
        recus.add(suivant);

        await().atMost(Duration.ofSeconds(45)).untilAsserted(() -> {
            String journal = sortie.getOut();
            assertThat(journal).contains("[stock-1] id=" + serie, "[stock-2] id=" + serie);
            for (var accuse : recus) {
                String trace = " id=" + accuse.id() + " partition=" + accuse.partition()
                        + " offset=" + accuse.offset() + " produit=Clavier quantité=2";
                assertThat(journal).containsOnlyOnce("[mail]" + trace);
                long stocks = journal.lines().filter(ligne -> ligne.contains("[stock-")
                        && ligne.contains(trace)).count();
                assertThat(stocks).isOne();
            }
        });
    }

    private Producteur.Accuse publier(RestClient api, String id) {
        var commande = new Commande(id, "Clavier", 2);
        var reponse = api.post().uri("/commandes").body(commande)
                .retrieve().toEntity(Producteur.Accuse.class);
        assertThat(reponse.getStatusCode().value()).isEqualTo(202);
        assertThat(reponse.getBody()).isNotNull();
        assertThat(reponse.getBody().id()).isEqualTo(id);
        return reponse.getBody();
    }
}
