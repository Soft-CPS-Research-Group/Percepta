# Shelly Cloud no Percepta

Extensão de leitura para Shelly EM e 3EM Gen1. Consulta apenas o estado na
[API Cloud v2](https://shelly-api-docs.shelly.cloud/cloud-control-api/communication-v2/).
Não exige alterações no dispositivo, no MQTT ou no Home Assistant.

## Ensaio sem serviços externos ao Percepta, exceto a Shelly Cloud

Na raiz do projeto, com as dependências instaladas, correr num terminal interativo.

```bash
python -m app.extension.telemetry_systems.shelly_cloud.probe
```

Também é possível usar a imagem local construída com o Dockerfile do projeto.

```bash
docker run --rm -it --read-only --tmpfs /tmp percepta:shelly-cloud-local \
  python -B -m app.extension.telemetry_systems.shelly_cloud.probe
```

Introduzir o Server URI da conta, os Device IDs hexadecimais separados por espaços
(até dez) e a chave no pedido oculto. A [chave da conta](https://shelly-api-docs.shelly.cloud/cloud-control-api/)
também permite controlo. Guardá-la fora do Git e dos logs. O ensaio usa a chave
em memória e faz duas consultas separadas por um minuto. O resultado indica as
diferenças em Wh por canal, pela ordem dos IDs únicos. Um resultado por dispositivo
confirma pelo menos um contador utilizável. Confirmar ainda os canais, o sentido das
pinças e as unidades antes de integrar. O ensaio não inicia filas ou armazenamento.

## Integração

- Usar o bloco `external_systems.telemetry_systems.shelly_cloud` do
  [exemplo de instância](percepta_instance_configuration.json) em
  `configs/percepta_instance_configuration.json`. Substituir o URL pelo Server URI
  HTTPS atribuído à conta. A chave vem de `connection_info.credentials.auth_key`
  no ficheiro local ignorado pelo Git, ou de `SHELLY_CLOUD_AUTH_KEY` se a primeira
  estiver ausente. Restringir o acesso ao ficheiro local.
- Adaptar os [exemplos com IDs fictícios](../../environment_files/environments_shelly_cloud.json).
  O exemplo de instância serve para testar a ingestão isolada. A configuração de
  produção mantém as ligações e os serviços do respetivo ambiente.
- Em `source_mapping`, `fetch_key` identifica o aparelho e `match_key` escolhe
  `emeters.0.total` ou `emeters.0.total_returned`, com canais de 0 a 2 conforme
  o modelo. Os [contadores Gen1](https://shelly-api-docs.shelly.cloud/gen1/)
  são acumulados em Wh. A primeira amostra fixa a referência. A diferença entre
  minutos consecutivos dá a energia do intervalo. No 3EM, manter `derived_sum`
  no fim do processamento. A potência total deriva das três energias de fase.
- A recolha é de minuto a minuto por ambiente, em lotes de até dez IDs distintos.
  Usar o mesmo identificador de sistema e o mesmo processo para a mesma conta.
  O launcher espera 1,1 s após cada consulta. Processos separados precisam de
  coordenação externa. `offset_seconds` permite desfasar o arranque da consulta
  dentro do minuto. Reservar tempo no `grace_period` para o desfasamento e a resposta.
- A data indica o fim do minuto de recolha. O adaptador verifica `unixtime`
  quando disponível. Sem esse campo não consegue distinguir uma resposta em cache
  de um contador constante. Uma falha, reinício ou descida do contador exige
  nova referência. Não se distribui o acumulado da falha pelo minuto seguinte.

## Testes locais com dados fictícios

```bash
python -B -m pytest -q -p no:cacheprovider tests/test_shelly_cloud.py
```
