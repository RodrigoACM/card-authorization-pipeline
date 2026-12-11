# Pipeline de autorizações de cartão

Projeto local de engenharia de dados com autorizações fictícias. A granularidade é **dia × faixa horária × bandeira × código de resposta**. Cada registro representa uma contagem de autorizações e seu valor autorizado agregado.

## Executar o gerador

Requer Python 3.12 ou 3.14. O gerador e os testes usam a biblioteca padrão.

```shell
python gerador.py --inicio 2026-01-02
python -m unittest -v
```

Para gerar outro dia ou o mesmo dia em um cenário de falha, use `--inicio` e, se necessário, outro `--destino`. Cada lote tem um ID estável por data e o gerador recusa sobrescrever um lote com conteúdo diferente.

```shell
python gerador.py --inicio 2026-01-02 --cenario volume_baixo --destino dados-gerados/volume-baixo
```

Os cenários `valor_zerado` e `negadas_altas` simulam, respectivamente, uma carga inconsistente e uma anomalia operacional em dados válidos. O parâmetro `--feriado` aplica o perfil de domingo à data informada.

## Fluxo do projeto

A fundação cobre a geração e seus testes. A API, landing zone, Airflow, camadas no PostgreSQL, dbt e Tableau serão construídos na sequência descrita no [plano de implementação e promoção](docs/plano-de-implementacao.md).
