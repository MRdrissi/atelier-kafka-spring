package ma.ateliers.kafka;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Positive;

public record Commande(@NotBlank String id, @NotBlank String produit, @Positive int quantite) {
}
