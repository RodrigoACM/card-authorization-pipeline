# Plano de implementação do pipeline de autorizações

O projeto demonstra um fluxo local de autorizações fictícias. O grão é **data × hora × bandeira × código de resposta**. Cada linha representa várias autorizações. A carga inicial cobre um ano, e a demonstração avança um D−1 de cada vez em janeiro e fevereiro. O destino é o PostgreSQL local, com relatórios e extrato no Tableau Desktop.

## Git e promoção

- **`main`** contém a versão aprovada para produção local.
- **`develop`** reúne mudanças prontas para teste integrado em `autorizacoes_dev`.
- **`codex/<mudanca>`** parte de `develop`. Toda mudança de código, SQL, parâmetros ou documentação entra por PR com os testes e as evidências correspondentes.
- **`codex/release-<versao>`** aponta para a revisão testada de `develop`. Uma segunda PR promove essa revisão para `main`. A configuração e as migrações são aplicadas em `autorizacoes_prod` depois do merge, com a versão registrada na execução.
- A CI do GitHub executa o que puder em ambiente descartável com dados sintéticos. A integração com Airflow, Postgres e Tableau locais é verificada em desenvolvimento. A promoção exige evidência dos testes da revisão que será promovida.
- O GitHub recebe código, SQL, testes, configurações de exemplo e documentação. Credenciais, lotes gerados, arquivos de quarentena, workbooks e extratos ficam locais.

**Bootstrap local.** `main` e `develop` compartilham um commit inicial vazio. O código, a documentação e a CI da primeira entrega entram por PR a partir de `codex/fundacao`. O arquivo da descoberta antiga do BCB fica fora das PRs deste projeto.

## Ordem proposta das PRs de implementação

| PR | Entrega | Evidência para o merge |
|---|---|---|
| 01 · Fundação | Gerador existente, testes, guia de execução, fluxo de branches e CI inicial. | Um lote normal por data reproduz o mesmo JSON. A chave do grão é única. Os cinco testes existentes passam. |
| 02 · Contrato, API e landing | Contrato JSON e manifesto. API `POST /lotes` grava o arquivo completo e registra a entrada. | Lote válido gravado, reenvio tratado sem duplicação e conflito de conteúdo identificado. O teste usa uma landing temporária. |
| 03 · Airflow e Bronze | Disparo da DAG pela API, migração da Bronze e auditoria de lote. A DAG consulta o lote pelo ID e carrega a partição. | Verificar no Postgres de desenvolvimento o volume recebido, a conciliação com o manifesto e o reprocessamento sem duplicação. |
| 04 · Qualidade e Silver | Validações de estrutura, quantidade, valores e códigos, com quarentena. Verificação de chegada do D−1, retries e alertas por e-mail. | Testar lote incompleto, lote com valores zerados, carga atrasada e falha transitória. Confirmar auditoria, recuperação e e-mail em ambiente de teste. |
| 05 · Gold e modelagem | Fato de autorizações, dimensões de calendário, hora, bandeira e resposta, views e modelo entidade-relacionamento. | Conciliar totais entre camadas e verificar ticket médio ponderado, calendário e janelas temporais. |
| 06 · Vigência e observabilidade | Regras de alertas versionadas. Indicadores de freshness, volume, desvios, rejeições e tempo de execução. | Um pico de negativas válido aparece na Gold com alerta. O mesmo lote histórico conserva o limite vigente ao ser reprocessado. |
| 07 · Tableau e documentação final | Relatório diário e saúde das cargas, dicionário de dados, lineage ponta a ponta e roteiro da demonstração. | Atualizar o extrato após um lote normal, um lote rejeitado e um incidente. Conferir as duas páginas e rastrear o resultado até o lote e a versão da regra. |

## Decisões para manter durante a implementação

- **Landing → Bronze → Silver → Gold.** O arquivo original permanece recuperável. A Gold do dia só é publicada após as verificações críticas.
- **Qualidade da carga e anomalia operacional têm resultados diferentes.** Divergência de manifesto e valores inválidos podem bloquear a publicação. Uma alta de negativas em dados válidos publica o dia com alerta. Volume muito abaixo do esperado, com arquivo consistente, pode ficar em revisão e gerar e-mail.
- **O calendário entra nas referências de volume.** Domingos e feriados têm um perfil diferente dos demais dias, inclusive na curva horária. A véspera de Natal pode ter o maior volume em uma hora, enquanto o sábado anterior ao Dia das Mães tem o maior total diário.
- **Os parâmetros têm vigência pela data de referência.** Cada execução guarda a configuração usada, a revisão de código e o identificador do lote.
- **As queries precisam sustentar a narrativa do relatório.** As views incluem a grade de 72 horas, aprovadas e negadas em oito dias, acumulados até o mesmo dia de corte, comparações históricas, ticket médio ponderado e ranking. Ausência de dados fica distinguível de volume zero.
- **Lineage e modelo entidade-relacionamento têm papéis próprios.** O primeiro segue gerador, API, arquivo, DAG, modelos e Tableau. O segundo mostra chaves, grão e relacionamentos das tabelas. O ID de lote liga as duas visões à execução que produziu o dado.
