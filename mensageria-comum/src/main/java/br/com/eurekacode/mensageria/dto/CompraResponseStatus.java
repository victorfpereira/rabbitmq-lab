package br.com.eurekacode.mensageria.dto;

/**
 * Valores de {@code CompraResponse.status} no JSON da API.
 */
public enum CompraResponseStatus {
    ACCEPTED("accepted"),
    ALREADY_PROCESSED("already_processed");

    private final String value;

    CompraResponseStatus(String value) {
        this.value = value;
    }

    public String value() {
        return value;
    }

    public boolean matches(String status) {
        return value.equals(status);
    }
}
