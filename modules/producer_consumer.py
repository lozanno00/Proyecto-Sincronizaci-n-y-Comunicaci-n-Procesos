"""
Módulo: productor-consumidor usando multiprocessing.
Entradas:
 - maxsize: tamaño del buffer
 - num_producers, num_consumers, items_per_producer: control de procesos
Salidas:
 - lista de items consumidos (Manager.list)
"""
from multiprocessing import Process, Semaphore, Lock, Manager, Value
import time
import random
import math

__all__ = [
	"BoundedBuffer",
	"run_producer_consumer",
	"run_unietaxi",
	"start_simulation",
	"pause_simulation",
	"resume_simulation",
	"stop_simulation",
	"get_simulation_state"
]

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

# --- Nuevas funciones y controlador para simulación en tiempo real (UNIETAXI) ---
# Worker de cliente (nivel módulo para spawn)
def _sim_client_worker(clients, requests, requests_lock, cid, count, grid_size, stop_flag, paused_flag, debug):
	for i in range(count):
		if stop_flag.value:
			break
		while paused_flag.value and not stop_flag.value:
			time.sleep(0.1)
		pickup = (random.randint(0, grid_size), random.randint(0, grid_size))
		dropoff = (random.randint(0, grid_size), random.randint(0, grid_size))
		req = {
			'client': cid,
			'req_id': i,
			'pickup': pickup,
			'dropoff': dropoff,
			'status': 'waiting'
		}
		# registrar cliente
		clients.append({'client': cid, 'x': pickup[0], 'y': pickup[1], 'status': 'waiting'})
		# añadir request con lock (usar acquire/release en lugar de "with")
		requests_lock.acquire()
		try:
			requests.append(req)
		finally:
			try:
				requests_lock.release()
			except Exception:
				# si release falla por alguna razón, ignorar para evitar bloqueo total
				pass
		# registrar evento de solicitud
		try:
			# events may be in controller; append if present
			_sim_controller_events = _sim_controller.get('events')
			if _sim_controller_events is not None:
				_sim_controller_events.append({
					'ts': time.time(),
					'ts_str': time.strftime("%H:%M:%S"),
					'icon': '🔵',
					'msg': f"Cliente-{cid:03d} solicitó taxi desde {pickup} a {dropoff}"
				})
		except Exception:
			pass
		if debug:
			print(f"[SIM-Client {cid}] req {i} => {pickup} -> {dropoff}")
		# tiempo hasta siguiente solicitud
		time.sleep(0.2 + random.random()*0.3)

# Worker de taxi (nivel módulo para spawn)
def _sim_taxi_worker(taxis, requests, requests_lock, completed, tid, stop_flag, paused_flag, grid_size, debug):
	# registrar taxi inicial con campos adicionales
	taxi_entry = {'taxi': tid, 'x': random.randint(0, grid_size), 'y': random.randint(0, grid_size), 'status': 'available', 'client': None, 'rating': round(3.5 + random.random()*1.5,1), 'trips':0, 'earnings':0.0}
	taxis.append(taxi_entry)
	loc_x = taxi_entry['x']; loc_y = taxi_entry['y']
	while not stop_flag.value:
		while paused_flag.value and not stop_flag.value:
			time.sleep(0.1)
		# tomar una request si hay
		req = None
		requests_lock.acquire()
		try:
			if len(requests) > 0:
				req = requests.pop(0)
		finally:
			try:
				requests_lock.release()
			except Exception:
				pass
		if req is None:
			time.sleep(0.1)
			continue

		# evento: asignación
		try:
			_events = _sim_controller.get('events')
			if _events is not None:
				# estimación distancia Manhattan
				dist = abs(loc_x - req['pickup'][0]) + abs(loc_y - req['pickup'][1])
				_events.append({'ts': time.time(), 'ts_str': time.strftime("%H:%M:%S"), 'icon':'🟢','msg': f"SISTEMA: Taxi-{tid:03d} asignado (distancia: {dist})"})
		except Exception:
			pass

		# actualizar status taxi -> to_pickup
		for t in taxis:
			if t['taxi'] == tid:
				t['status'] = 'to_pickup'
				t['client'] = req['client']
		# mover hacia pickup paso a paso (para visualización)
		tx, ty = req['pickup']
		steps = max(1, abs(tx - loc_x) + abs(ty - loc_y))
		for s in range(steps):
			if stop_flag.value: break
			while paused_flag.value and not stop_flag.value:
				time.sleep(0.1)
			# avance simple hacia destino
			if loc_x < tx: loc_x += 1
			elif loc_x > tx: loc_x -= 1
			if loc_y < ty: loc_y += 1
			elif loc_y > ty: loc_y -= 1
			# actualizar taxi pos
			for t in taxis:
				if t['taxi'] == tid:
					t['x'], t['y'] = loc_x, loc_y
			time.sleep(0.03)

		# evento: pickup
		try:
			_events = _sim_controller.get('events')
			if _events is not None:
				_events.append({'ts': time.time(), 'ts_str': time.strftime("%H:%M:%S"), 'icon':'🟡','msg': f"Taxi-{tid:03d} recogió a Cliente-{req['client']:03d}"})
		except Exception:
			pass

		# pickup -> en viaje
		for t in taxis:
			if t['taxi'] == tid:
				t['status'] = 'with_client'
		dx, dy = req['dropoff']
		trip_steps = max(1, abs(dx - loc_x) + abs(dy - loc_y))
		for s in range(trip_steps):
			if stop_flag.value: break
			while paused_flag.value and not stop_flag.value:
				time.sleep(0.1)
			if loc_x < dx: loc_x += 1
			elif loc_x > dx: loc_x -= 1
			if loc_y < dy: loc_y += 1
			elif loc_y > dy: loc_y -= 1
			for t in taxis:
				if t['taxi'] == tid:
					t['x'], t['y'] = loc_x, loc_y
			time.sleep(0.04)
		# viaje completado
		fare = round((abs(req['pickup'][0]-req['dropoff'][0]) + abs(req['pickup'][1]-req['dropoff'][1])) * 0.5,2)
		completed.append({'taxi': tid, 'client': req['client'], 'req_id': req['req_id'], 'fare': fare, 'pickup': req['pickup'], 'dropoff': req['dropoff'], 'ts': time.time(), 'ts_str': time.strftime("%H:%M:%S")})
		# actualizar taxi a disponible y acumular stats
		for t in taxis:
			if t['taxi'] == tid:
				t['status'] = 'available'
				t['client'] = None
				# actualizar trips y earnings
				t['trips'] = t.get('trips', 0) + 1
				t['earnings'] = round(t.get('earnings', 0.0) + fare, 2)
		# evento: viaje completado
		try:
			_events = _sim_controller.get('events')
			if _events is not None:
				_events.append({'ts': time.time(), 'ts_str': time.strftime("%H:%M:%S"), 'icon':'🟠','msg': f"Viaje completado. Costo: ${fare}"})
		except Exception:
			pass

		# simular calificación aleatoria y registrar evento
		rating = int(random.choice([4,5,5,3,4]))
		for t in taxis:
			if t['taxi'] == tid:
				# actualizar rating (simple promedio incremental)
				old = t.get('rating', 4.0)
				# small smoothing: new = (old*0.7 + rating*0.3)
				t['rating'] = round(old*0.7 + rating*0.3,1)
		try:
			_events = _sim_controller.get('events')
			if _events is not None:
				_events.append({'ts': time.time(), 'ts_str': time.strftime("%H:%M:%S"), 'icon':'⭐','msg': f"Cliente-{req['client']:03d} calificó con {rating} estrellas"})
		except Exception:
			pass

		# pequeña espera antes de siguiente asignación
		time.sleep(0.05)

# Controlador simple (singleton)
_sim_controller = {
	'proc_list': None,
	'manager': None,
	'taxis': None,
	'clients': None,
	'requests': None,
	'requests_lock': None,
	'completed': None,
	'stop_flag': None,
	'paused_flag': None
}

def start_simulation(grid_size=50, num_clients=6, num_taxis=3, requests_per_client=4, debug=False):
	"""
	Inicia simulación en background; retorna True si arrancó.
	"""
	if _sim_controller['proc_list'] is not None:
		return False  # ya corriendo
	mgr = Manager()
	taxis = mgr.list()
	clients = mgr.list()
	requests = mgr.list()
	requests_lock = mgr.Lock()
	completed = mgr.list()
	events = mgr.list()
	# flags de control para los procesos
	stop_flag = Value('b', False)
	paused_flag = Value('b', False)

	procs = []
	# lanzar clientes
	for c in range(num_clients):
		p = Process(target=_sim_client_worker, args=(clients, requests, requests_lock, c, requests_per_client, grid_size, stop_flag, paused_flag, debug))
		procs.append(p)
	# lanzar taxis
	for t in range(num_taxis):
		p = Process(target=_sim_taxi_worker, args=(taxis, requests, requests_lock, completed, t, stop_flag, paused_flag, grid_size, debug))
		procs.append(p)

	for p in procs:
		p.start()

	_sim_controller.update({
		'proc_list': procs,
		'manager': mgr,
		'taxis': taxis,
		'clients': clients,
		'requests': requests,
		'requests_lock': requests_lock,
		'completed': completed,
		'events': events,
		'stop_flag': stop_flag,
		'paused_flag': paused_flag,
	})
	return True

# funciones de control faltantes (exportadas en __all__)
def pause_simulation():
	ctr = _sim_controller
	if ctr.get('paused_flag') is None:
		return False
	try:
		ctr['paused_flag'].value = True
		return True
	except Exception:
		return False

def resume_simulation():
	ctr = _sim_controller
	if ctr.get('paused_flag') is None:
		return False
	try:
		ctr['paused_flag'].value = False
		return True
	except Exception:
		return False

def stop_simulation():
	ctr = _sim_controller
	if ctr.get('proc_list') is None:
		return False
	# indicar parada
	if ctr.get('stop_flag') is not None:
		try:
			ctr['stop_flag'].value = True
		except Exception:
			pass
	# join y terminate
	for p in list(ctr.get('proc_list', [])):
		try:
			if p.is_alive():
				p.join(timeout=1)
			if p.is_alive():
				try:
					p.terminate()
				except Exception:
					pass
				p.join(timeout=0.5)
		except Exception:
			pass
	# limpiar controlador
	ctr['proc_list'] = None
	ctr['manager'] = None
	ctr['taxis'] = None
	ctr['clients'] = None
	ctr['requests'] = None
	ctr['requests_lock'] = None
	ctr['completed'] = None
	ctr['events'] = None
	ctr['stop_flag'] = None
	ctr['paused_flag'] = None
	return True

def get_simulation_state():
	ctr = _sim_controller
	if ctr.get('proc_list') is None:
		return {'running': False}
	# snapshots seguros
	try:
		taxis = list(ctr['taxis']) if ctr.get('taxis') is not None else []
		clients = list(ctr['clients']) if ctr.get('clients') is not None else []
		requests = list(ctr['requests']) if ctr.get('requests') is not None else []
		completed = list(ctr['completed']) if ctr.get('completed') is not None else []
		events = list(ctr.get('events') or [])
	except Exception:
		taxis, clients, requests, completed, events = [], [], [], [], []

	# estadísticas
	total_earnings = sum([c.get('fare', 0) for c in completed])
	available = sum(1 for t in taxis if t.get('status') == 'available')
	total_taxis = len(taxi)
	clients_waiting = len(requests)
	services_active = sum(1 for t in taxis if t.get('status') != 'available') + clients_waiting

	ratings = [t.get('rating', 0) for t in taxis if t.get('rating') is not None]
	avg_rating = round(sum(ratings) / len(ratings), 1) if ratings else 0.0

	# servicios por hora (24h simplificado)
	hour_buckets = {}
	for c in completed:
		ts = c.get('ts')
		if ts:
			h = time.localtime(ts).tm_hour
			hour_buckets[h] = hour_buckets.get(h, 0) + 1
	now_h = time.localtime().tm_hour
	services_by_hour = []
	for i in range(24):
		h = (now_h - i) % 24
		services_by_hour.append({'hour': h, 'count': hour_buckets.get(h, 0)})
	services_by_hour.reverse()

	events_sorted = sorted(events, key=lambda e: e.get('ts', 0))
	events_tail = events_sorted[-50:]

	paused_val = False
	if ctr.get('paused_flag') is not None:
		try:
			paused_val = bool(ctr['paused_flag'].value)
		except Exception:
			paused_val = False

	return {
		'running': True,
		'paused': paused_val,
		'taxis': taxis,
		'clients': clients,
		'requests': requests,
		'completed': completed,
		'events': events_tail,
		'stats': {
			'services_active': services_active,
			'services_completed_today': len(completed),
			'taxis_available': available,
			'total_taxis': total_taxis,
			'clients_waiting': clients_waiting,
			'total_earnings': round(total_earnings, 2),
			'avg_rating': avg_rating,
			'services_by_hour': services_by_hour
		}
	}