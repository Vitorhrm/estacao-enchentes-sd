import unittest
from system import assinar_mensagem, buscar_quorum, decidir_cobertura, verificar_assinatura


class TesteRegras(unittest.TestCase):
    def test_chuva_fecha_cobertura(self):
        """Confere o fechamento automático e o bloqueio da abertura sob chuva."""
        self.assertTrue(decidir_cobertura("AUTO", {"chovendo": True}, False))
        self.assertTrue(decidir_cobertura("ABRIR", {"chovendo": True}, True))

    def test_tempo_seco(self):
        """Confere que a cobertura fechada só reabre com pedido do operador."""
        amostra = {"chovendo": False}
        self.assertTrue(decidir_cobertura("AUTO", amostra, True))
        self.assertFalse(decidir_cobertura("AUTO", amostra, False))
        self.assertFalse(decidir_cobertura("ABRIR", amostra, True))
        self.assertTrue(decidir_cobertura("FECHAR", amostra, False))

    def test_sensor_indisponivel(self):
        """Confere que uma abertura exige confirmação recente de tempo seco."""
        self.assertTrue(decidir_cobertura("ABRIR", {}, True))
        self.assertFalse(decidir_cobertura("AUTO", {}, False))
        self.assertTrue(decidir_cobertura("FECHAR", {}, False))

    def test_assinatura(self):
        """Confere que uma alteração invalida o HMAC."""
        mensagem = assinar_mensagem("chave", {"fechada": True})
        self.assertTrue(verificar_assinatura("chave", mensagem))
        self.assertFalse(verificar_assinatura("chave", dict(mensagem, fechada=False)))

    def test_quorum(self):
        """Confere que qualquer posição exige três votos iguais."""
        self.assertIsNone(buscar_quorum({"c1": True, "c2": True, "c3": False}))
        self.assertIs(buscar_quorum({"c1": True, "c2": True, "c3": True}), True)
        self.assertIs(buscar_quorum({"c1": False, "c2": False, "c3": False}), False)


if __name__ == "__main__":
    unittest.main()
