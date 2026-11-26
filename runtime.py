"""Processos MQTT, persistência local e middleware de objetos remotos."""
import argparse
import asyncio
import json
import logging
import os
from pathlib import Path
import queue
import sqlite3
import threading
import time
import uuid
from xmlrpc.server import SimpleXMLRPCServer

from amqtt.broker import Broker
import paho.mqtt.client as mqtt
from system import MODOS, NOS, PREFIXO_MQTT, json_canonico, decidir_cobertura, buscar_quorum, assinar_mensagem, verificar_assinatura

REGISTRO = logging.getLogger("estufa")

def obter_chave(nome):
    """Lê a chave de autenticação provisionada para o componente."""
    return os.environ["SD_KEY_" + nome.upper()]

class BarramentoMQTT:
    def __init__(self, porta, topicos, tratar_mensagem):
        """Conecta ao broker e aguarda a confirmação das assinaturas."""
        self.pronto = threading.Event()
        self.cliente = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
        self.cliente.on_connect = lambda cliente, usuario, opcoes, codigo_retorno, propriedades: (
            cliente.subscribe([(PREFIXO_MQTT + topico, 1) for topico in topicos])
            if topicos else self.pronto.set()
        )
        self.cliente.on_subscribe = lambda cliente, usuario, id_mensagem, codigos, propriedades: self.pronto.set()

        # O Paho chama este callback na thread de rede MQTT.
        def receber(cliente, usuario, pacote):
            """Decodifica o JSON e encaminha a mensagem ao componente."""
            try:
                dados = json.loads(pacote.payload)
                if isinstance(dados, dict):
                    tratar_mensagem(pacote.topic[len(PREFIXO_MQTT):], dados)
            except (ValueError, KeyError, TypeError, OverflowError):
                REGISTRO.warning("Mensagem inválida em %s", pacote.topic)

        self.cliente.on_message = receber
        self.cliente.connect("127.0.0.1", porta)
        self.cliente.loop_start()
        if not self.pronto.wait(5):
            self.fechar()
            raise TimeoutError("Broker MQTT indisponível")

    def publicar(self, topico, dados):
        """Publica uma mensagem JSON no prefixo da estufa com QoS 1."""
        return self.cliente.publish(PREFIXO_MQTT + topico, json_canonico(dados), qos=1)

    def fechar(self):
        """Encerra a conexão MQTT e aguarda a thread de rede."""
        self.cliente.disconnect()
        self.cliente.loop_stop()

def abrir_diario(caminho):
    """Abre um diário SQLite local com gravação durável."""
    banco = sqlite3.connect(caminho, check_same_thread=False)
    banco.execute("PRAGMA journal_mode=WAL")
    banco.execute("PRAGMA synchronous=FULL")
    banco.execute("CREATE TABLE IF NOT EXISTS journal (id TEXT PRIMARY KEY, record TEXT NOT NULL)")
    return banco

def ler_registro(banco, identificador):
    """Busca o registro de uma rodada ou de um comando pelo identificador."""
    linha = banco.execute("SELECT record FROM journal WHERE id=?", (identificador,)).fetchone()
    return json.loads(linha[0]) if linha else None

def gravar_registro(banco, identificador, registro):
    """Persiste o registro antes de devolver o controle ao chamador."""
    with banco:
        banco.execute("INSERT INTO journal VALUES (?, ?)", (identificador, json_canonico(registro)))

async def executar_broker(porta):
    """Executa o broker MQTT local até o encerramento do processo."""
    servidor = Broker({
        "listeners": {"default": {"type": "tcp", "bind": f"127.0.0.1:{porta}"}},
        "plugins": {"amqtt.plugins.authentication.AnonymousAuthPlugin": {"allow_anonymous": True}},
    })
    await servidor.start()
    try:
        await asyncio.Future()
    finally:
        await servidor.shutdown()

def executar_controlador(argumentos):
    """Inicializa uma réplica com diário próprio e chave individual."""
    banco = abrir_diario(argumentos.diretorio_dados / f"{argumentos.no}.sqlite")
    barramento = None

    def tratar(topico, pedido):
        """Autentica a rodada, persiste o voto e aplica a falha de teste configurada."""
        if not verificar_assinatura(obter_chave(argumentos.no), pedido):
            return
        id_rodada = pedido["round"]
        registro = ler_registro(banco, id_rodada)
        if registro is None:
            fechada = decidir_cobertura(pedido["acao"], pedido["sample"], pedido["previous"])
            if argumentos.falha == "wrong":
                fechada = not fechada
            voto = assinar_mensagem(obter_chave(argumentos.no), {"round": id_rodada, "node": argumentos.no, "fechada": fechada})
            registro = {"request": pedido, "vote": voto}
            # A réplica grava o voto antes de responder, inclusive na simulação de queda.
            gravar_registro(banco, id_rodada, registro)
        if registro["request"] != pedido:
            return
        if argumentos.falha == "crash":
            os._exit(17)
        if argumentos.falha == "forge":
            barramento.publicar("vote", {**registro["vote"], "node": "c2"})
            return
        barramento.publicar("vote", registro["vote"])

    barramento = BarramentoMQTT(argumentos.porta_mqtt, [f"round/{argumentos.no}"], tratar)
    aguardar_encerramento(barramento)

def executar_atuador(argumentos):
    """Inicializa o atuador simulado com persistência entre reinicializações."""
    banco = abrir_diario(argumentos.diretorio_dados / "actuator.sqlite")
    barramento = None

    def tratar(topico, comando):
        """Responde a consultas e confirma comandos depois de registrar sua aplicação."""
        if not verificar_assinatura(obter_chave("command"), comando):
            return
        id_rodada = comando["round"]
        if topico == "probe":
            linha = banco.execute("SELECT record FROM journal ORDER BY rowid DESC LIMIT 1").fetchone()
            estado_atual = json.loads(linha[0]) if linha else {"fechada": False, "acao": "AUTO"}
            id_consulta = comando.get("lookup")
            recibo = ler_registro(banco, id_consulta) if id_consulta else None
            estado = {
                "round": id_rodada,
                "fechada": estado_atual["fechada"],
                "acao": estado_atual["acao"],
                "receipt": recibo,
            }
            barramento.publicar("state", assinar_mensagem(obter_chave("ack"), estado))
            return
        identificador = comando["id"]
        anterior = ler_registro(banco, identificador)
        if anterior:
            situacao = "applied" if (anterior["acao"], anterior["fechada"]) == (
                comando["acao"], comando["fechada"]) else "conflict"
        else:
            anterior = {"fechada": comando["fechada"], "acao": comando["acao"]}
            gravar_registro(banco, identificador, anterior)
            situacao = "applied"
        barramento.publicar("ack", assinar_mensagem(obter_chave("ack"), {"round": id_rodada, "id": identificador,
                                           "status": situacao, **anterior}))

    barramento = BarramentoMQTT(argumentos.porta_mqtt, ["command", "probe"], tratar)
    aguardar_encerramento(barramento)

def aguardar_encerramento(barramento):
    """Mantém o componente disponível para receber mensagens MQTT."""
    try:
        print("READY", flush=True)
        threading.Event().wait()
    finally:
        barramento.fechar()

class MiddlewareEstufa:
    def __init__(self, porta, tempo_limite_votos):
        """Inicializa a caixa de entrada do RPC e as assinaturas MQTT."""
        self.leitura_chuva = None
        self.fila_respostas = queue.Queue()
        self.tempo_limite = tempo_limite_votos
        self.barramento = BarramentoMQTT(porta, ["sensor/chuva", "vote", "ack", "state"], self.receber)

    def receber(self, topico, mensagem):
        """Atualiza sensores autenticados ou enfileira respostas de uma rodada."""
        if topico == "sensor/chuva":
            chovendo = mensagem.get("chovendo")
            if type(chovendo) is bool and verificar_assinatura(obter_chave("sensor"), mensagem):
                if abs(time.time() - mensagem["instante"]) < 5:
                    self.leitura_chuva = (time.monotonic(), chovendo)
            return
        self.fila_respostas.put((topico, mensagem))

    def receber_respostas_rodada(self, id_rodada, topico, tempo_limite):
        """Consome apenas respostas da rodada e do tópico esperados até o prazo."""
        prazo = time.monotonic() + tempo_limite
        while True:
            try:
                canal, dados = self.fila_respostas.get(timeout=max(0, prazo - time.monotonic()))
            except queue.Empty:
                return
            if canal == topico and dados.get("round") == id_rodada:
                yield dados
            if time.monotonic() >= prazo:
                return

    def consultar_atuador(self, identificador=None):
        """Consulta o estado do atuador e, opcionalmente, o recibo de um comando."""
        id_rodada = uuid.uuid4().hex
        self.barramento.publicar("probe", assinar_mensagem(obter_chave("command"), {"round": id_rodada, "lookup": identificador}))
        return next((dados for dados in self.receber_respostas_rodada(id_rodada, "state", 1)
                     if verificar_assinatura(obter_chave("ack"), dados)), None)

    def obter_amostra(self):
        """Retorna a leitura de chuva apenas se recebida nos últimos cinco segundos."""
        leitura = self.leitura_chuva
        if leitura is None or time.monotonic() - leitura[0] > 5:
            return {}
        return {"chovendo": leitura[1]}

    def consultar_estado(self):
        """Combina a telemetria recente com o estado confirmado da cobertura."""
        estado = self.consultar_atuador()
        if estado is None:
            return {"status": "ACTUATOR_OFFLINE", "sample": self.obter_amostra()}
        return {"status": "OK", "sample": self.obter_amostra(), "fechada": estado["fechada"], "acao": estado["acao"]}

    def solicitar_cobertura(self, acao, identificador):
        """Valida o pedido, coleta quórum e aguarda a confirmação do atuador."""
        if acao not in MODOS or not isinstance(identificador, str) or not 1 <= len(identificador) <= 80:
            return {"status": "INVALID_REQUEST"}
        anterior = self.consultar_atuador(identificador)
        if anterior is None:
            return {"status": "ACTUATOR_OFFLINE"}
        recibo = anterior.get("receipt")
        if recibo is not None:
            situacao = "OK" if recibo["acao"] == acao else "ID_CONFLICT"
            return {"status": situacao, "id": identificador, "fechada": recibo["fechada"], "replayed": True}
        id_rodada = uuid.uuid4().hex
        # Todas as réplicas votam sobre a mesma fotografia da telemetria.
        pedido = {
            "round": id_rodada,
            "acao": acao,
            "sample": self.obter_amostra(),
            "previous": anterior["fechada"],
        }
        for no in NOS:
            self.barramento.publicar(f"round/{no}", assinar_mensagem(obter_chave(no), pedido))
        votos = {}
        # A janela limitada também coleta votos tardios para mostrar divergências.
        for voto in self.receber_respostas_rodada(id_rodada, "vote", self.tempo_limite):
            no = voto.get("node")
            if no not in NOS or type(voto.get("fechada")) is not bool:
                continue
            if verificar_assinatura(obter_chave(no), voto):
                # QoS 1 pode repetir mensagens. Cada réplica só conta uma vez.
                votos.setdefault(no, voto["fechada"])
        fechada = buscar_quorum(votos)
        if fechada is None:
            return {"status": "NO_QUORUM", "votes": votos}
        comando = {"round": id_rodada, "id": identificador, "acao": acao, "fechada": fechada}
        self.barramento.publicar("command", assinar_mensagem(obter_chave("command"), comando))
        for confirmacao in self.receber_respostas_rodada(id_rodada, "ack", 1.5):
            if confirmacao.get("id") == identificador and verificar_assinatura(obter_chave("ack"), confirmacao):
                situacao = "OK" if confirmacao["status"] == "applied" else "ID_CONFLICT"
                return {"status": situacao, "id": identificador, "fechada": confirmacao["fechada"], "votes": votos}
        return {"status": "UNKNOWN_OUTCOME", "id": identificador, "votes": votos}

def executar_middleware(argumentos):
    """Atende as chamadas XML-RPC e verifica periodicamente a política automática."""
    intermediario = MiddlewareEstufa(argumentos.porta_mqtt, argumentos.tempo_limite_votos)
    with SimpleXMLRPCServer(("127.0.0.1", argumentos.porta_rpc), logRequests=False) as servidor:
        servidor.register_function(intermediario.consultar_estado)
        servidor.register_function(intermediario.solicitar_cobertura, "solicitar_cobertura")
        # O servidor atende uma chamada de cada vez. Assim, uma rodada usa a fila por vez.
        servidor.timeout = 0.25
        proxima_verificacao = time.monotonic() + 1
        print("READY", flush=True)
        try:
            while True:
                servidor.handle_request()
                if not argumentos.manual and time.monotonic() >= proxima_verificacao:
                    situacao = intermediario.consultar_estado()
                    if situacao["status"] == "OK":
                        fechada = situacao["fechada"]
                        if decidir_cobertura("AUTO", situacao["sample"], fechada) != fechada:
                            intermediario.solicitar_cobertura("AUTO", uuid.uuid4().hex)
                    proxima_verificacao = time.monotonic() + 1
        finally:
            intermediario.barramento.fechar()

def executar_sensor(argumentos):
    """Publica a leitura simulada de chuva a cada meio segundo."""
    barramento = BarramentoMQTT(argumentos.porta_mqtt, [], lambda *ignorados: None)
    try:
        print("READY", flush=True)
        while True:
            dados = {"chovendo": argumentos.chovendo, "instante": time.time()}
            amostra = assinar_mensagem(obter_chave("sensor"), dados)
            barramento.publicar("sensor/chuva", amostra).wait_for_publish(2)
            time.sleep(0.5)
    finally:
        barramento.fechar()

def principal():
    """Interpreta os argumentos e inicia o componente solicitado."""
    analisador = argparse.ArgumentParser()
    analisador.add_argument("componente", metavar="role", choices=["broker", "controller", "actuator", "middleware", "sensor"])
    analisador.add_argument("--mqtt", dest="porta_mqtt", type=int, default=18883)
    analisador.add_argument("--rpc", dest="porta_rpc", type=int, default=18080)
    analisador.add_argument("--data", dest="diretorio_dados", type=Path, default=Path("data"))
    analisador.add_argument("--node", dest="no", choices=NOS)
    analisador.add_argument("--fault", dest="falha", choices=["crash", "wrong", "forge"])
    analisador.add_argument("--manual", action="store_true", help="Executa decisões apenas sob demanda")
    analisador.add_argument("--vote-timeout", dest="tempo_limite_votos", type=float, default=0.8)
    analisador.add_argument("--chuva", dest="chovendo", action="store_true")
    argumentos = analisador.parse_args()
    if argumentos.componente == "controller" and argumentos.no is None:
        analisador.error("O controlador exige --node.")
    if argumentos.componente == "broker":
        asyncio.run(executar_broker(argumentos.porta_mqtt))
        return
    argumentos.diretorio_dados.mkdir(parents=True, exist_ok=True)
    {"controller": executar_controlador, "actuator": executar_atuador, "middleware": executar_middleware, "sensor": executar_sensor}[argumentos.componente](argumentos)

if __name__ == "__main__":
    logging.basicConfig(level=logging.WARNING)
    principal()
