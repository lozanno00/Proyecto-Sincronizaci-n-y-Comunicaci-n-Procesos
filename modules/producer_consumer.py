"""
Módulo: productor-consumidor usando multiprocessing.
Entradas:
 - maxsize: tamaño del buffer
 - num_producers, num_consumers, items_per_producer: control de procesos
Salidas:
 - lista de items consumidos (Manager.list)
"""
from multiprocessing import Process, Semaphore, Lock, Manager
import time
import random

__all__ = ["BoundedBuffer", "run_producer_consumer", "run_unietaxi"]

class BoundedBuffer:
	def __init__(self, maxsize, manager):
		self.maxsize = maxsize
		self.buffer = manager.list()
		self.empty = Semaphore(maxsize)   # slots libres
		self.full = Semaphore(0)         # items disponibles
		self.mutex = Lock()

	def produce(self, item):
		self.empty.acquire()
		self.mutex.acquire()
		try:
			self.buffer.append(item)
		finally:
			self.mutex.release()
			self.full.release()

	def consume(self, timeout=None):
		"""
		Consume un item; si timeout es distinto de None intenta adquirir con espera.
		Retorna None si no se pudo adquirir (evita bloqueo indefinido).
		"""
		# nota: Semaphore.acquire() no soporta timeout en todas las plataformas de la misma forma,
		# pero en Python sí acepta timeout. Devolvemos None si falla.
		acquired = self.full.acquire(timeout=timeout)
		if not acquired:
			return None
		self.mutex.acquire()
		try:
			item = self.buffer.pop(0)
		finally:
			self.mutex.release()
			self.empty.release()
		return item

def run_producer_consumer(maxsize=5, num_producers=2, num_consumers=2, items_per_producer=10, debug=False, join_timeout=5):
	"""
	Corre el escenario y retorna la lista de items consumidos.
	- join_timeout: segundos a esperar para join de cada proceso antes de forzar terminate.
	"""
	manager = Manager()
	consumed = manager.list()
	buf = BoundedBuffer(maxsize, manager)

	def producer(pid, count):
		for i in range(count):
			item = f"P{pid}-item{i}"
			buf.produce(item)
			if debug:
				print(f"[Producer {pid}] produced {item}")
			time.sleep(random.random()*0.01)

	def consumer(cid, total_expected):
		# consume hasta que se hayan consumido total_expected por todos o timeout
		while True:
			# condición de salida: cuando total alcanzado
			if len(consumed) >= total_expected:
				break
			item = buf.consume(timeout=0.5)
			if item is None:
				# no hay items en el intervalo; volver a comprobar condición de salida
				continue
			consumed.append((cid, item))
			if debug:
				print(f"[Consumer {cid}] consumed {item}")
			time.sleep(random.random()*0.01)

	total_items = num_producers * items_per_producer
	procs = []
	for p in range(num_producers):
		procs.append(Process(target=producer, args=(p, items_per_producer)))
	for c in range(num_consumers):
		procs.append(Process(target=consumer, args=(c, total_items)))

	for p in procs:
		p.start()
	for p in procs:
		p.join(timeout=join_timeout)

	# Forzar terminación de procesos aún activos (evita que la aplicación quede colgada)
	for p in procs:
		if p.is_alive():
			try:
				p.terminate()
			except Exception:
				pass
			p.join(timeout=1)

	return list(consumed)

def run_unietaxi(grid_size=50, num_clients=8, num_taxis=3, requests_per_client=4, buf_size=10, debug=False, join_timeout=5):
	"""
	Simulación simple del sistema UNIETAXI usando un buffer de solicitudes.
	Entradas:
	 - grid_size: tamaño del área (coordenadas 0..grid_size)
	 - num_clients, num_taxis, requests_per_client: control de procesos
	 - buf_size: tamaño del buffer de solicitudes
	Salida:
	 - lista de dicts con viajes completados: {taxi, client, req_id, fare}
	Notas:
	 - Clientes generan solicitudes (pickup, dropoff) y las colocan en la cola.
	 - Taxis consumen solicitudes, simulan traslado hacia pickup y luego al destino.
	 - La asignación es FCFS (el primer taxi libre que saque la solicitud la atiende).
	"""
	manager = Manager()
	completed = manager.list()
	buf = BoundedBuffer(buf_size, manager)

	def client(cid, count):
		for i in range(count):
			pickup = (random.randint(0, grid_size), random.randint(0, grid_size))
			dropoff = (random.randint(0, grid_size), random.randint(0, grid_size))
			req = {
				'client': cid,
				'req_id': i,
				'pickup': pickup,
				'dropoff': dropoff,
				'card_masked': f"****{random.randint(1000,9999)}"
			}
			buf.produce(req)
			if debug:
				print(f"[Client {cid}] request {i} -> pickup {pickup} dropoff {dropoff}")
			time.sleep(random.random()*0.05)

	def taxi(tid, total_expected):
		# posición inicial aleatoria por taxi
		loc = (random.randint(0, grid_size), random.randint(0, grid_size))
		while True:
			if len(completed) >= total_expected:
				break
			req = buf.consume(timeout=1)
			if req is None:
				continue
			# calcular distancias Manhattan (simple)
			d_to_pick = abs(loc[0] - req['pickup'][0]) + abs(loc[1] - req['pickup'][1])
			# simular tiempo hasta pickup
			time.sleep(d_to_pick * 0.01)
			# simular trayecto pickup -> dropoff
			d_trip = abs(req['pickup'][0] - req['dropoff'][0]) + abs(req['pickup'][1] - req['dropoff'][1])
			time.sleep(d_trip * 0.02)
			# actualizar ubicación del taxi al destino
			loc = req['dropoff']
			# cálculo simple de tarifa
			fare = round(d_trip * 0.5, 2)
			completed.append({
				'taxi': tid,
				'client': req['client'],
				'req_id': req['req_id'],
				'fare': fare,
				'pickup': req['pickup'],
				'dropoff': req['dropoff']
			})
			if debug:
				print(f"[Taxi {tid}] served client {req['client']} req {req['req_id']} fare {fare}")
			time.sleep(random.random()*0.01)

	total_reqs = num_clients * requests_per_client
	procs = []
	for c in range(num_clients):
		procs.append(Process(target=client, args=(c, requests_per_client)))
	for t in range(num_taxis):
		procs.append(Process(target=taxi, args=(t, total_reqs)))

	for p in procs:
		p.start()
	for p in procs:
		p.join(timeout=join_timeout)

	# Forzar terminación de procesos aún activos
	for p in procs:
		if p.is_alive():
			try:
				p.terminate()
			except Exception:
				pass
			p.join(timeout=1)

	return list(completed)