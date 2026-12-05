package br.ufes.soe.ar.streams.vizinhanca;

import br.ufes.soe.ar.allen.Allen;
import br.ufes.soe.ar.allen.RelacaoAllen;
import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

/**
 * Resultado de um join stream-stream entre intervalos de estacoes vizinhas.
 * {@link #relacao()} e a relacao de Allen de {@code a} em relacao a {@code b}.
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public record ParDeIntervalos(IntervaloVizinho a, IntervaloVizinho b) {

    @JsonIgnore
    public RelacaoAllen relacao() {
        return Allen.relacao(a.intervalo().intervalo(), b.intervalo().intervalo());
    }

    /** O self-join tambem junta um intervalo com ele mesmo; esses pares nao interessam. */
    @JsonIgnore
    public boolean mesmaEstacao() {
        return a.intervalo().idEstacao() == b.intervalo().idEstacao();
    }
}
