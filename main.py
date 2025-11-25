"""
Main runner: orquesta los módulos y guarda salida mínima en consola.
"""

from tests import test_cases

if __name__ == "__main__":
	print("Iniciando pruebas de sincronización y comunicación entre procesos")
	test_cases.test_producer_consumer()
	test_cases.test_readers_writers()
	print("Ejecución completada.")