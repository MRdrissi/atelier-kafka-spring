package ma.ateliers.kafka;

import jakarta.validation.Valid;
import java.util.concurrent.CompletableFuture;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.*;

@RestController
class ApiKafka {
    private final Producteur producteur;

    ApiKafka(Producteur producteur) {
        this.producteur = producteur;
    }

    // Seule la confirmation du broker est attendue, les consommateurs restent indépendants.
    @PostMapping("/commandes")
    @ResponseStatus(HttpStatus.ACCEPTED)
    CompletableFuture<Producteur.Accuse> commander(@Valid @RequestBody Commande commande) {
        return producteur.publier(commande);
    }
}
