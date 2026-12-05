package br.ufes.soe.ar.streams.regional;

import br.ufes.soe.ar.modelo.Faixa;
import br.ufes.soe.ar.modelo.Medicao;
import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

/** O que a F7 guarda de cada estacao: o suficiente para o alerta e o painel. */
@JsonIgnoreProperties(ignoreUnknown = true)
public record LeituraResumo(int idEstacao, String localizacao, String municipio,
                            double iqar, String poluente) {

    public static LeituraResumo de(Medicao m) {
        return new LeituraResumo(m.idEstacao(), m.localizacao(), m.municipio(), m.iqar(), m.poluenteCritico());
    }

    /** Moderada ou pior: IQAr acima do limite da faixa Boa. */
    @JsonIgnore
    public boolean emEpisodio() {
        return iqar > Faixa.LIMITE_FAIXA_BOA;
    }

    @JsonIgnore
    public Faixa faixa() {
        return Faixa.doIqar(iqar);
    }
}
