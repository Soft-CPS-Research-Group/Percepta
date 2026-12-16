# Shelly Cloud no Percepta

Extensão de leitura para Shelly EM e 3EM Gen1. Consulta apenas o estado na
[API Cloud v2](https://shelly-api-docs.shelly.cloud/cloud-control-api/communication-v2/).
Não exige alterações no dispositivo, no MQTT ou no Home Assistant.

## Ensaio direto com a Shelly Cloud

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
(até dez) e a chave inteira no pedido oculto. Incluir o prefixo, mesmo quando
só a parte final parece hexadecimal. Se ocorrer HTTP 401, confirmar que o
servidor e a chave pertencem à mesma residência. A [chave da conta](https://shelly-api-docs.shelly.cloud/cloud-control-api/)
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
  O exemplo cobre a recolha e o processamento EnergAIze em testes locais. Para
  arrancar a aplicação completa, integrar os blocos na configuração da instalação
  e manter as suas ligações entre serviços. O exemplo omite as filas, o modelo e
  os destinos de atuação. Remover a entidade solar e as respetivas regras se não
  existir medição de produção. Quando está configurada e falha, `missing_data`
  permite assinalar o balanço incompleto com `generated` e a produção em falta.
- Em `source_mapping`, `fetch_key` identifica o aparelho e `match_key` escolhe
  `emeters.0.total` ou `emeters.0.total_returned`, com canais de 0 a 2 conforme
  o modelo. Os [contadores Gen1](https://shelly-api-docs.shelly.cloud/gen1/)
  são acumulados em Wh. A primeira amostra fixa a referência. A diferença entre
  minutos consecutivos dá a energia do intervalo. No 3EM, manter `derived_sum`
  no fim do processamento. A potência total deriva das três energias de fase.
- A recolha é de minuto a minuto por ambiente, em lotes de até dez IDs distintos.
  No mesmo processo, os ambientes partilham um intervalo mínimo de 1,1 s
  entre inícios de pedidos, mesmo com threads distintas. Processos ou contentores
  separados precisam de coordenação externa. `offset_seconds` permite desfasar o arranque da consulta
  dentro do minuto. Reservar tempo no `grace_period` para o desfasamento e a resposta.
- A data indica o fim do minuto de recolha. O adaptador verifica a hora UTC
  `_updated` do estado na Cloud. Usa `unixtime` quando falta `_updated`, pois
  o relógio do aparelho pode ficar parado mesmo com o contador a avançar.
  Sem ambos os campos não distingue uma resposta em cache de um contador
  constante. O ensaio assinala respostas repetidas. Uma consulta por minuto
  não garante uma atualização por minuto. Uma falha, reinício ou descida do contador exige
  nova referência. Não se distribui o acumulado da falha pelo minuto seguinte.

## Testes locais com dados fictícios

```bash
python -B -m pytest -q -p no:cacheprovider tests/test_shelly_cloud.py
```

## Distribuição por minuto para uma instalação privada

Para um único Shelly EM com rede e solar, sem partilha REC, modelos ou atuadores,
o Runtime pode selecionar `app.extension.telemetry_systems.shelly_cloud.collection.ShellyCollectionLauncher`
como `application_launcher.path` e definir `distribute_intervals` como `true`
em `connection_configuration.connection_info` do conector. Usar ambos em conjunto.

O conector consulta o estado uma vez por minuto. Entre duas atualizações distintas
reparte a variação do contador pelos segundos de cada minuto UTC. Guarda a fração
final em memória até o minuto fechar e publica os minutos completos pela ordem da
medição. O primeiro minuto incompleto depois de um arranque é omitido. A energia
distribuída e as potências que dela dependem têm `generated: true`. Um par exato
de leituras nas duas fronteiras de um minuto conserva `generated: false`.

Uma resposta repetida não gera um zero. Sem hora válida ou sem nova leitura não
se fecha o minuto. Atrasos até 24 horas são recuperáveis durante a execução.
Falhas mais longas, canais inválidos ou contadores que recuam exigem uma nova
referência. Não se recuperam automaticamente leituras anteriores ao arranque.
