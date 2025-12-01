"""
Runner de pruebas.
Ejecutar: python -m tests.test_cases
Genera salidas en consola que permiten verificar comportamiento y casos extremos.
"""
from modules import run_producer_consumer, run_readers_writers, run_unietaxi

def test_producer_consumer():
	print("Test 1: productor-consumidor básico")
	c = run_producer_consumer(maxsize=5, num_producers=2, num_consumers=2, items_per_producer=10, debug=False)
	print(f"Total consumidos: {len(c)} (esperado 20)\n")

	print("Test 2: buffer pequeño (maxsize=1)")
	c2 = run_producer_consumer(maxsize=1, num_producers=3, num_consumers=2, items_per_producer=5, debug=False)
	print(f"Total consumidos: {len(c2)} (esperado 15)\n")

def test_readers_writers():
	print("Test RW: 3 lectores, 2 escritores")
	log = run_readers_writers(num_readers=3, num_writers=2, ops_per_process=5, debug=False)
	writes = [e for e in log if e[0]=='W']
	print(f"Operaciones totales registradas: {len(log)} (writes: {len(writes)})\n")

def test_unietaxi():
	print("Test UNIETAXI: simulación rápida")
	trips = run_unietaxi(grid_size=20, num_clients=4, num_taxis=2, requests_per_client=3, buf_size=5, debug=False)
	print(f"Viajes completados: {len(trips)} (esperado 12)\n")

if __name__ == "__main__":
	test_producer_consumer()
	test_readers_writers()
	test_unietaxi()
	print("Pruebas finalizadas.")
