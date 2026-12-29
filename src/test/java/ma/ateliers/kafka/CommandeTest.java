package ma.ateliers.kafka;

import jakarta.validation.Validation;
import org.junit.jupiter.api.Test;
import static org.assertj.core.api.Assertions.assertThat;

class CommandeTest {
    @Test
    void accepteUneCommandeComplete() {
        try (var factory = Validation.buildDefaultValidatorFactory()) {
            var valide = new Commande("1", "Clavier", 2);
            assertThat(factory.getValidator().validate(valide)).isEmpty();
        }
    }

    @Test
    void exigeUnIdUnProduitEtUneQuantitePositive() {
        try (var factory = Validation.buildDefaultValidatorFactory()) {
            var invalide = new Commande(" ", null, 0);
            assertThat(factory.getValidator().validate(invalide)).hasSize(3);
        }
    }
}
