"""Regras e autenticação das mensagens do protótipo."""
import hashlib
import hmac
import json

PREFIXO_MQTT = "estufa/v1/"
NOS = ("c1", "c2", "c3", "c4")
MODOS = ("AUTO", "ABRIR", "FECHAR")

def json_canonico(dados):
    """Serializa os dados de forma estável para persistência e cálculo do HMAC."""
    return json.dumps(dados, sort_keys=True, separators=(",", ":"), allow_nan=False)

def assinar_mensagem(chave, dados):
    """Acrescenta um HMAC-SHA256 que autentica o conteúdo da mensagem."""
    assinatura = hmac.new(chave.encode(), json_canonico(dados).encode(), hashlib.sha256).hexdigest()
    return {**dados, "mac": assinatura}

def verificar_assinatura(chave, mensagem):
    """Verifica a autenticação da mensagem sem comparar o HMAC byte a byte com igualdade comum."""
    dados = {campo: valor for campo, valor in mensagem.items() if campo != "mac"}
    assinatura = mensagem.get("mac")
    return isinstance(assinatura, str) and hmac.compare_digest(assinatura, assinar_mensagem(chave, dados)["mac"])

def decidir_cobertura(acao, amostra, fechada_antes):
    """Retorna True para fechada e False para aberta."""
    chovendo = amostra.get("chovendo")
    if acao == "FECHAR" or chovendo is True:
        return True
    # Uma abertura exige leitura recente que confirme tempo seco.
    if acao == "ABRIR" and chovendo is False:
        return False
    return fechada_antes

def buscar_quorum(votos):
    """Retorna a decisão apoiada por três nós distintos ou None se faltar quórum."""
    for valor in (True, False):
        if sum(voto is valor for voto in votos.values()) >= 3:
            return valor
    return None
