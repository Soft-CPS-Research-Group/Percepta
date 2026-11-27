# Percepta

O Percepta recebe dados de sistemas externos (contadores, carregadores, baterias, mercados, previsões), trata-os (dados
em falta, repetidos, fora de ordem, frequências diferentes), envia-os ao modelo de decisão e despacha as decisões para
os sistemas de destino.

## O que é preciso

- Python 3.12 (é a versão da imagem Docker).
- RabbitMQ, MongoDB e o serviço do modelo, nos endereços que a configuração indica (ver "Serviços").
- A configuração da instância em `configs/percepta_instance_configuration.json` e um ficheiro de environments.

## Instalar

A partir da raiz do projeto:

```
python -m venv venv
```

Ativar o ambiente virtual:

- Windows (PowerShell): `venv\Scripts\Activate.ps1`
- Linux e macOS: `source venv/bin/activate`

Instalar as dependências:

```
pip install -r requirements.txt
```

## Configurar

### Configuração da instância

O Percepta lê sempre `configs/percepta_instance_configuration.json`, relativo à pasta de onde é corrido (o caminho está
fixo em `app/core/launchers/run_application.py`). A pasta `configs/` está no `.gitignore`, por isso cada máquina tem a
sua, com as suas credenciais. Nela estão:

- `frequency`, `grace_period` e `timezone`: de quanto em quanto tempo os dados são processados, e quanto se espera
  pelas últimas mensagens de cada período.
- `data_issue_handling_approaches`: os tratamentos de dados, aplicados por esta ordem. O `derived_sum` tem de ser o
  último.
- `external_systems`: como ligar a cada Telemetry System, Target System e ao modelo.
- `inter_container_communication`: o RabbitMQ interno do Percepta.
- `runtime_data_storage`: o MongoDB.
- `schema_storage.connection_configuration.connection_info.file_path`: o ficheiro de environments que é usado.

### Environments

Um environment descreve uma instalação: as entidades, os parâmetros de cada uma (unidade, periodicidade, como são
agregados), e de onde vem cada parâmetro (o `source_mapping` de cada Telemetry System). O ficheiro a usar é o do
`file_path` acima. Há alguns na pasta `environment_files/`:

- `environments.json`: os environments do living lab.
- `environments_em3.json`: um só dispositivo, um Shelly EM3, ligado ao `cleanwatts_2`.

O Percepta lança todos os environments do ficheiro, um de cada vez. Se um falhar, para tudo o que já arrancou.

Um parâmetro com `derived_from` (sempre uma lista, mesmo com um só id) é entregue aos Telemetry Systems que fornecem os
parâmetros da lista. Não aparece no `source_mapping`: o valor é construído pelo adaptador ou, no caso de uma soma de
energias, pelo tratamento `derived_sum`.

## Serviços

Com a configuração que está nos ficheiros do projeto, o Percepta liga-se a:

| Serviço | Endereço | Para quê |
|---|---|---|
| RabbitMQ | `localhost:5672`, vhosts `percepta_internal` e `percepta_rec` | Comunicação entre os containers e com a REC |
| MongoDB | `localhost:27017` | Dados de execução |
| Modelo de decisão | `http://localhost:8000` (`POST /inference`) | Inferência |
| Telemetry e Target Systems | os que a configuração indicar | Dados e decisões |

Para testar sem o modelo real, usa o mock em `mock_energaize/` (ver o `README.md` dessa pasta): responde sem decisões, por
isso nada é enviado aos Target Systems.

## Correr

A partir da raiz do projeto, com o ambiente virtual ativo:

```
python -m app.core.launchers.run_application
```

Para parar, `Ctrl+C`: o Percepta pára os containers de cada environment e termina.

Se a configuração estiver errada (um ficheiro que não existe, um valor inválido), o Percepta escreve
`Percepta could not start: ...` com a causa e termina com o código 1.

## Correr com Docker

A imagem (`python:3.12-slim`) só leva a pasta `app/` e o `requirements.txt`. A configuração e os environments não vão na
imagem, por isso têm de ser montados:

```
docker build -t percepta .
docker run --rm -it --init \
  -v "$(pwd)/configs:/percepta/configs" \
  -v "$(pwd)/environment_files:/percepta/environment_files" \
  percepta
```

No Windows (PowerShell), troca `$(pwd)` por `${PWD}` e as barras `\` do fim de linha por acentos graves.

A configuração usa `localhost` para o RabbitMQ, o MongoDB e o modelo. Dentro do contentor, `localhost` é o próprio
contentor. Se esses serviços estiverem na tua máquina, usa `--network host` (Linux) ou troca o `localhost` da
configuração por `host.docker.internal` (Windows e macOS).

`-it --init` serve para o `Ctrl+C` chegar ao Percepta (ver o `README.md` do `mock_energaize/`).

## Logs

A consola mostra o nível definido em `logging.console_level`. Cada componente de cada environment escreve também
`logs/<environment>/<componente>/<componente>.log`, com o tamanho máximo de `logging.log_files.max_size`.

## Mais informação

- `docs/`: diagramas (`.puml`) e o formato da mensagem do algoritmo (`algorithm_message_format_README.md`).
- `mock_energaize/README.md`: como correr o mock do modelo.
