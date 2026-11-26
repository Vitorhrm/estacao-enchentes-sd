"""Objeto remoto usado pelo terminal e pela demonstração."""
from xmlrpc.client import ServerProxy
from uuid import uuid4

class ClienteEstufa:
    def __init__(self, porta=18080):
        """Prepara o proxy XML-RPC do middleware local."""
        self.remoto = ServerProxy(f"http://127.0.0.1:{porta}/RPC2")

    def consultar_estado(self):
        """Consulta a telemetria e o último estado confirmado pelo atuador."""
        return self.remoto.consultar_estado()

    def solicitar_cobertura(self, acao, id_pedido=None):
        """Envia a ação de cobertura e usa o mesmo ID em uma repetição."""
        return self.remoto.solicitar_cobertura(acao, id_pedido or uuid4().hex)
