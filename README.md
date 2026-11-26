# Estufa com cobertura retrátil automática

Trabalho prático de Sistemas Distribuídos. Um sensor simulado publica se está chovendo. A estufa fecha a cobertura ao detectar chuva. Quando o tempo seca, a cobertura permanece fechada até o operador pedir a abertura.

## Executar no Windows

Abra o PowerShell na pasta do projeto. Com o `uv` instalado (já disponível no ambiente usado neste trabalho):

```powershell
uv venv --python 3.12 --seed
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
.\.venv\Scripts\python.exe demo.py --split
```

Com uma instalação padrão de Python 3.12, você também pode criar o ambiente com `py -3.12 -m venv .venv`.

O **Monitor** mostra a chuva e a posição confirmada. No **Publicador**, digite:

| Comando | Resultado |
| --- | --- |
| `chuva` | Simula chuva. A cobertura fecha automaticamente. |
| `seco` | Simula tempo seco. A posição é mantida. |
| `abrir` | Solicita a abertura. Exige uma leitura recente de tempo seco. |
| `fechar` | Solicita o fechamento manual. |
| `sair` | Encerra a demo. |

A demo começa em tempo seco com a cobertura aberta. Depois de mudar o cenário, espere o Monitor exibir a leitura antes de mandar um comando. Um retorno `OK` com `fechada: True` depois de `abrir` indica que o atuador confirmou a posição fechada.

## Verificar o trabalho

```powershell
.\.venv\Scripts\python.exe -m unittest -v
.\.venv\Scripts\python.exe demo.py --verify
```

A verificação sobe os componentes em processos locais com um broker MQTT real. Ela confere fechamento automático, reabertura manual, queda de réplica, voto divergente, rejeição de identidade inválida, ausência de quórum, repetição de pedido e recuperação do estado após reiniciar o atuador. Cada execução usa portas locais e bancos temporários.

## Explicar o código

1. Em `system.py`, mostre `decidir_cobertura()`. Chuva ou fechamento manual resulta em cobertura fechada. Abertura manual exige tempo seco. Nos demais casos, a posição se mantém.
2. Em `client.py`, mostre `ClienteEstufa`. A classe chama `consultar_estado()` e `solicitar_cobertura()` no middleware via XML-RPC.
3. Em `runtime.py`, mostre `MiddlewareEstufa.solicitar_cobertura()`. O middleware reúne a amostra, pede os votos e aguarda a confirmação do atuador.
4. No mesmo arquivo, mostre `executar_controlador()` e `executar_atuador()`. A réplica grava seu voto antes de responder. O atuador registra a aplicação antes de confirmar.
5. Em `demo.py`, mostre `executar_verificacao()` para explicar como os cenários de falha foram testados.

## Arquitetura e limites

O sensor publica em `estufa/v1/sensor/chuva`. O middleware envia uma rodada MQTT por réplica com a mesma entrada. São necessários três votos autenticados e iguais entre C1, C2, C3 e C4. O atuador assina os tópicos de comando e consulta. O cliente recebe `OK` após a confirmação do registro pelo atuador. Se o ID for repetido com a mesma ação, ele recupera o recibo anterior.

O sensor é único. Uma leitura expira após cinco segundos sem atualização e, sem uma leitura recente de tempo seco, o pedido de abertura mantém a cobertura fechada se ela já estiver fechada. A tolerância a uma falha se aplica às réplicas do controlador. Broker, middleware e atuador têm uma instância cada. Os diários locais guardam as rodadas recebidas e os votos, sem cópia retroativa após uma indisponibilidade. O HMAC autentica mensagens no protótipo local. A cobertura é simulada em SQLite.
