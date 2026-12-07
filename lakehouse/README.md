# Emendas parlamentares no Airflow, Spark e Delta Lake

Na raiz do projeto, com o Docker Desktop em modo Linux, execute:

```powershell
docker compose -f lakehouse/compose.yaml run --build --rm airflow
```

O comando inicia uma execução manual da DAG `emendas_lakehouse` com `dag.test()` do Airflow 2.10.5. Esse modo executa os operadores reais em sequência e grava os estados no banco local do Airflow. Não requer servidor web ou agendador permanente. O primeiro build baixa Java 17, Spark 3.5.3 e os JARs Delta 3.2.1. As etapas seguintes funcionam localmente.

## Caminho dos dados

1. A DAG extrai os ZIPs de `Emendas dados` e converte o texto Latin-1 para UTF-8. O lote abrange a base macro, os arquivos auxiliares e arquivos anuais de documentos e apoiamentos.
2. Na Bronze, o DuckDB interpreta o CSV com todas as colunas de origem como texto. O Spark grava oito tabelas Delta e associa os registros ao arquivo e lote de origem. Os nomes de origem ficam registrados no controle do lote.
3. Na Silver, o Spark SQL trata tipos e aplica as regras de `sql/regras.json`. Linhas com erro vão para tabelas Delta de quarentena. Avisos seguem para a análise. Cada lote mantém o histórico separado. O gate interrompe o avanço quando uma fonte fica vazia ou mais de 1% das linhas de uma tabela entra em quarentena.
4. Na Gold, o Spark executa as consultas de `sql/gold` e grava dimensões, fatos e a curva de execução em Delta. O relatório de qualidade também é uma tabela Delta. A exportação relê as tabelas Delta e gera os arquivos compactos usados pelo Power BI.
5. Para o retrato original, a tarefa final compara os arquivos exportados com a Gold que alimentou o PBIX. Ao ampliar o histórico, ela também reconstrói uma referência independente em DuckDB a partir dos CSV do lote. A comparação usa diferenças nos dois sentidos, considerando linhas repetidas. O campo técnico `parametros.gerado_em` é excluído porque identifica o momento de cada geração. O relatório também compara os cartões financeiros, as medianas e as contagens das sete janelas de primeiro pagamento.

## Saídas

Os arquivos de cada execução aprovada ficam em `lakehouse/resultado/<lote>/`. A pasta só é disponibilizada depois de concluir a reconciliação e a cópia. O arquivo `reconciliacao.json` contém o identificador da DAG run, a data dos dados e as diferenças por tabela. Um relatório de divergências também é gravado na raiz de `resultado` quando a conferência financeira ou a comparação das tabelas falha.

O volume Docker `pei-emendas_dados` mantém as tabelas Delta em `/lake/lotes/<lote>/`, os logs de transação `_delta_log` e o banco do Airflow em `/lake/airflow`.

No Power BI Desktop, abra `PEI - Emendas Gold do Airflow.pbix` e clique em **Atualizar**. A consulta `UltimoLoteGold` procura os comprovantes em `lakehouse/resultado`, verifica se a execução da DAG terminou com sucesso e confere o identificador da execução com a reconciliação do lote. Entre as execuções válidas, escolhe a de término mais recente. As 12 tabelas usam essa consulta. O campo `parametros[Lote Gold]` identifica o lote importado. Se o projeto mudar de computador ou de diretório, ajuste a pasta raiz na consulta uma única vez.

A chave técnica `linha_hash` mantém a convenção histórica do BI. A primeira versão incluiu no hash o campo `filename` do leitor CSV. O cálculo reproduz esse identificador lógico de arquivo, inclusive o prefixo antigo, sem depender de o diretório histórico existir. A coluna `ocorrencia` preserva a multiplicidade de linhas idênticas.

Após a DAG concluir com sucesso, `execucao_airflow.json` na pasta do lote registra o estado, o início e o fim de cada tarefa. As sete janelas da estimativa usam meses de 30 dias. O denominador inclui somente emendas ainda sem primeiro pagamento no marco escolhido e com observação disponível por mais 90 dias até a data de referência.

A referência e os valores esperados do PBIX correspondem ao retrato de 12/11/2026. Para um novo período, mantenha esta referência para o teste de regressão e valide as novas métricas contra a versão de BI correspondente.


## Incluir exercícios anteriores

Baixe os ZIPs anuais de [Emendas por documento](https://portaldatransparencia.gov.br/download-de-dados/emendas-parlamentares-documentos) e de [Apoiamento](https://portaldatransparencia.gov.br/download-de-dados/apoiamento-emendas-parlamentares-documentos) e coloque-os na pasta `Emendas dados`, junto aos ZIPs já utilizados. O fluxo reconhece o ano pelo nome do CSV interno: `AAAA_EmendasParlamentares_PorDocumento.csv` e `AAAA_ApoiamentoEmendasParlamentares.csv`. Cada fonte deve ter anos contínuos na sua própria cobertura. Mantenha uma única cópia de cada arquivo. O período do primeiro pagamento começa no primeiro ano de documentos disponíveis e termina na última data de documento válido.

A conferência histórica executa os três scripts DuckDB em `lakehouse/referencia` sobre a mesma entrada e compara todas as 12 tabelas nos dois sentidos. O relatório também mostra as contagens e taxas de primeiro pagamento por ano de primeiro empenho, além dos valores para todos os anos juntos.

Com o Airflow standalone aberto, use **Trigger DAG** em `emendas_lakehouse`. O Airflow grava o comprovante ao terminar com sucesso. Se precisar reemitir o comprovante de uma execução concluída, use `docker exec pei-airflow-web python /project/dags/emendas.py --comprovante RUN_ID`. Para executar pelo terminal com `dag.test()`, use o Docker Compose com o agendador da interface parado para evitar que as mesmas tarefas sejam executadas em dois processos. Depois, clique em **Atualizar** no Power BI e confira **Ano do primeiro empenho** na página **Chance de primeiro pagamento** do arquivo `PEI - Histórico de primeiro pagamento.pbix`.
