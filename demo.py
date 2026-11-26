"""Inicia processos separados e executa cenários verificáveis."""
import argparse
import json
import os
from pathlib import Path
import secrets
import socket
import sqlite3
import subprocess
import sys
import tempfile
import time
from contextlib import closing, contextmanager
from uuid import uuid4

import paho.mqtt.client as cliente_mqtt

from client import ClienteEstufa
from system import NOS

PASTA_PROJETO = Path(__file__).resolve().parent

def iniciar_python(arquivo, *argumentos, ambiente=None, **opcoes):
    """Inicia um subprocesso Python que pode ser encerrado diretamente."""
    ambiente_filho = dict(os.environ if ambiente is None else ambiente)
    executavel = sys.executable
    if os.name == "nt" and sys.prefix != sys.base_prefix:
        # No Windows, o lançador do venv cria outro processo. Use o Python
        # base mantendo o venv para que terminate() alcance o processo real.
        executavel = sys._base_executable
        ambiente_filho["__PYVENV_LAUNCHER__"] = sys.executable
    return subprocess.Popen([executavel, str(PASTA_PROJETO / arquivo), *argumentos], env=ambiente_filho, **opcoes)

def encontrar_porta_livre():
    """Encontra uma porta TCP local disponível para o laboratório."""
    with socket.socket() as conexao:
        conexao.bind(("127.0.0.1", 0))
        return conexao.getsockname()[1]

@contextmanager
def estacao(diretorio, falhas=None, manual=True, abrir_terminal_publicador=False):
    """Inicia os processos da estação e os encerra ao sair do contexto."""
    porta_mqtt, porta_rpc = encontrar_porta_livre(), encontrar_porta_livre()
    processos = {}
    ambiente = dict(os.environ, PYTHONUNBUFFERED="1")
    for nome in (*NOS, "sensor", "command", "ack"):
        ambiente["SD_KEY_" + nome.upper()] = secrets.token_hex(32)

    def iniciar(nome, componente, *opcoes_cli):
        """Inicia um componente com acesso apenas às suas credenciais."""
        credenciais = {
            "controller": (nome,), "sensor": ("sensor",),
            "actuator": ("command", "ack"), "broker": (),
            "middleware": (*NOS, "sensor", "command", "ack"),
        }[componente]
        ambiente_filho = {chave: valor for chave, valor in ambiente.items() if not chave.startswith("SD_KEY_")}
        ambiente_filho.update({f"SD_KEY_{chave.upper()}": ambiente[f"SD_KEY_{chave.upper()}"] for chave in credenciais})
        processo = iniciar_python(
            "runtime.py", componente, "--mqtt", str(porta_mqtt),
            "--rpc", str(porta_rpc), "--data", str(diretorio), *opcoes_cli,
            ambiente=ambiente_filho, stdout=subprocess.DEVNULL,
        )
        processos[nome] = processo
        return processo

    def aguardar_condicao(condicao, detalhe):
        """Espera uma condição observável com prazo limitado."""
        prazo = time.monotonic() + 8
        while time.monotonic() < prazo:
            try:
                resultado = condicao()
                if resultado:
                    return resultado
            except OSError:
                pass
            time.sleep(0.08)
        raise TimeoutError(detalhe)

    def broker_disponivel():
        """Verifica se o broker aceita uma conexão MQTT local."""
        sonda = cliente_mqtt.Client(cliente_mqtt.CallbackAPIVersion.VERSION2)
        try:
            sonda.connect("127.0.0.1", porta_mqtt, keepalive=5)
            return True
        finally:
            sonda.disconnect()

    try:
        iniciar("broker", "broker")
        aguardar_condicao(broker_disponivel, "O broker não iniciou")
        for no in NOS:
            falha = (falhas or {}).get(no)
            iniciar(no, "controller", "--node", no, *(["--fault", falha] if falha else []))
        iniciar("actuator", "actuator")
        iniciar("middleware", "middleware", *(["--manual"] if manual else []))
        if abrir_terminal_publicador:
            ambiente_publicador = dict(os.environ, SD_KEY_SENSOR=ambiente["SD_KEY_SENSOR"])
            processos["publisher"] = iniciar_python(
                "demo.py", "--publisher", str(porta_mqtt), str(porta_rpc),
                ambiente=ambiente_publicador, creationflags=subprocess.CREATE_NEW_CONSOLE,
            )
        else:
            iniciar("sensor", "sensor")
        cliente = ClienteEstufa(porta_rpc)
        def estacao_pronta():
            """Espera uma leitura de chuva e uma resposta do atuador."""
            estado = cliente.consultar_estado()
            return estado["status"] == "OK" and "chovendo" in estado["sample"]

        aguardar_condicao(estacao_pronta, "Telemetria ou atuador indisponível")
        yield cliente, iniciar, processos, aguardar_condicao
    finally:
        for processo in processos.values():
            if processo.poll() is None:
                processo.terminate()
        for processo in processos.values():
            try:
                processo.wait(3)
            except subprocess.TimeoutExpired:
                processo.kill()
                processo.wait()

def contar_registros(diretorio, nome):
    """Conta os registros persistidos no diário de um componente."""
    with closing(sqlite3.connect(diretorio / f"{nome}.sqlite")) as banco:
        return banco.execute("SELECT COUNT(*) FROM journal").fetchone()[0]

def executar_verificacao():
    """Executa cenários com processos reais e verifica estado, recibos e votos."""
    cenarios = (
        ("normal", {}, "OK",
         "Os quatro controladores concordaram. O atuador confirmou o comando, devolveu o mesmo recibo na repetição e recuperou o estado após reiniciar."),
        ("queda em plena rodada", {"c1": "crash"}, "OK",
         "C1 gravou o voto e caiu antes de responder. C2, C3 e C4 formaram quórum e o cliente recebeu OK após a confirmação do atuador."),
        ("voto divergente autenticado", {"c1": "wrong"}, "OK",
         "C1 enviou um voto válido, mas contrário. Os três votos iguais dos demais controladores formaram quórum."),
        ("identidade falsificada", {"c1": "forge"}, "OK",
         "C1 tentou se passar por C2. O HMAC rejeitou a mensagem falsificada e os três votos legítimos formaram quórum."),
        ("perda de quorum", {"c1": "crash", "c2": "wrong"}, "NO_QUORUM",
         "C1 caiu e C2 votou contra. Com apenas dois votos a favor, o middleware retornou NO_QUORUM e o atuador registrou zero aplicações. Resultado esperado."),
    )
    for nome, falhas, esperado, explicacao in cenarios:
        with tempfile.TemporaryDirectory() as pasta:
            diretorio = Path(pasta)
            with estacao(diretorio, falhas) as (cliente, iniciar, processos, aguardar):
                id_pedido = uuid4().hex
                resultado = cliente.solicitar_cobertura("FECHAR", id_pedido)
                assert resultado["status"] == esperado, resultado
                assert cliente.consultar_estado()["fechada"] is (esperado == "OK")
                assert contar_registros(diretorio, "actuator") == (1 if esperado == "OK" else 0)
                if falhas.get("c1") == "crash":
                    assert processos["c1"].wait(2) == 17
                if falhas.get("c1") == "wrong":
                    assert resultado["votes"]["c1"] is False
                if falhas.get("c1") == "forge":
                    assert set(resultado["votes"]) == {"c2", "c3", "c4"}
                assert all(contar_registros(diretorio, no) == 1 for no in NOS)
                if not falhas:
                    assert cliente.solicitar_cobertura("FECHAR", id_pedido)["replayed"] is True
                    assert cliente.solicitar_cobertura("ABRIR", id_pedido)["status"] == "ID_CONFLICT"
                    assert contar_registros(diretorio, "actuator") == 1
                    processos["actuator"].terminate()
                    processos["actuator"].wait(3)
                    iniciar("actuator", "actuator")
                    assert aguardar(lambda: cliente.consultar_estado().get("fechada"), "Estado persistido não recuperado")
                    processos["sensor"].terminate()
                    processos["sensor"].wait(3)
                    iniciar("sensor", "sensor", "--chuva")
                    aguardar(lambda: cliente.consultar_estado()["sample"].get("chovendo") is True, "Chuva indisponível")
                    assert cliente.solicitar_cobertura("ABRIR")["fechada"] is True
                print(json.dumps({"scenario": nome, **resultado}, ensure_ascii=False), flush=True)
                print(f"  {explicacao}\n", flush=True)

    with tempfile.TemporaryDirectory() as pasta:
        with estacao(Path(pasta), manual=False) as (cliente, iniciar, processos, aguardar):
            assert cliente.consultar_estado()["fechada"] is False
            processos["sensor"].terminate()
            processos["sensor"].wait(3)
            iniciar("sensor", "sensor", "--chuva")
            aguardar(lambda: cliente.consultar_estado().get("fechada") is True, "A chuva não fechou a cobertura")
            processos["sensor"].terminate()
            processos["sensor"].wait(3)
            iniciar("sensor", "sensor")
            aguardar(lambda: cliente.consultar_estado()["sample"].get("chovendo") is False, "Tempo seco indisponível")
            assert cliente.consultar_estado()["fechada"] is True
            assert cliente.solicitar_cobertura("ABRIR")["fechada"] is False
            print("AUTO: a chuva fechou a cobertura. A abertura exigiu tempo seco e pedido do operador.", flush=True)


def executar_publicador(porta, porta_rpc):
    """Publica cenários MQTT e envia comandos do operador por XML-RPC."""
    os.system("title Publisher - Estufa")
    cenarios = {"chuva": ("--chuva",), "seco": ()}
    acoes = {"abrir": "ABRIR", "fechar": "FECHAR"}
    cliente = ClienteEstufa(porta_rpc)
    print("Sensor MQTT: chuva, seco")
    print("Controle XML-RPC: abrir, fechar")
    print("Encerrar: sair")
    sensor = None
    try:
        acao = "seco"
        while acao != "sair":
            if acao in cenarios:
                if sensor is not None:
                    sensor.terminate()
                    sensor.wait(3)
                sensor = iniciar_python(
                    "runtime.py", "sensor", "--mqtt", str(porta), *cenarios[acao],
                    cwd=tempfile.gettempdir(), stdout=subprocess.DEVNULL,
                )
                print(f"Cenário MQTT: {acao}")
            elif acao in acoes:
                resultado = cliente.solicitar_cobertura(acoes[acao])
                print(resultado)
                if acao == "abrir" and resultado.get("fechada") is True:
                    print("A cobertura permaneceu fechada. A abertura exige leitura de tempo seco.")
            else:
                print("Use chuva, seco, abrir, fechar ou sair.")
            acao = input("publisher> ").strip().lower()
    except (KeyboardInterrupt, EOFError):
        pass
    finally:
        if sensor is not None and sensor.poll() is None:
            sensor.terminate()
            sensor.wait(3)

def executar_demo():
    """Abre um terminal de publicação e exibe a telemetria neste terminal."""
    if os.name != "nt":
        raise SystemExit("A demonstração em dois terminais requer Windows. Use --verify para rodar os testes neste sistema.")
    os.system("title Monitor - Estufa")
    with tempfile.TemporaryDirectory() as pasta:
        with estacao(Path(pasta), manual=False, abrir_terminal_publicador=True) as (cliente, _, processos, _):
            print("Monitor XML-RPC | altere o cenário no Publisher. Ctrl+C encerra.")
            while processos["publisher"].poll() is None:
                estado = cliente.consultar_estado()
                amostra = estado["sample"]
                chuva = {True: "sim", False: "não"}.get(amostra.get("chovendo"), "sem leitura recente")
                cobertura = {True: "fechada", False: "aberta"}.get(estado.get("fechada"), "indisponível")
                print(f"{time.strftime('%H:%M:%S')} | chuva: {chuva} | cobertura: {cobertura}", flush=True)
                time.sleep(1)

if __name__ == "__main__":
    analisador = argparse.ArgumentParser()
    analisador.add_argument("--verify", dest="verificar", action="store_true")
    analisador.add_argument("--split", dest="dois_terminais", action="store_true", help="Abre Publisher e Monitor (acao padrão no Windows)")
    analisador.add_argument("--publisher", dest="publicador", type=int, nargs=2, help=argparse.SUPPRESS)
    argumentos = analisador.parse_args()
    if argumentos.verificar:
        executar_verificacao()
    else:
        try:
            if argumentos.publicador is not None:
                executar_publicador(*argumentos.publicador)
            else:
                executar_demo()
        except (KeyboardInterrupt, EOFError):
            pass
