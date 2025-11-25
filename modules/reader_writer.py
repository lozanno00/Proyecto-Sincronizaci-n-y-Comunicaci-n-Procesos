"""
Módulo: lectores-escritores.
Entradas:
 - num_readers, num_writers, ops_per_process
Salida:
 - registro de operaciones (Manager.list) con tuplas ('R'/'W', id, value)
"""
from multiprocessing import Process, Lock, Manager
import time
import random

__all__ = ["run_readers_writers"]

def run_readers_writers(num_readers=3, num_writers=2, ops_per_process=5, debug=False, join_timeout=5):
    manager = Manager()
    log = manager.list()
    shared = manager.dict()
    shared['value'] = 0

    rw_mutex = Lock()        # protege acceso a recurso para escritores/primer lector
    readcount_lock = Lock()
    readcount = manager.Value('i', 0)

    def reader(rid, ops):
        for _ in range(ops):
            # entrada sección lectora
            readcount_lock.acquire()
            readcount.value += 1
            if readcount.value == 1:
                rw_mutex.acquire()
            readcount_lock.release()

            # sección crítica lectora
            val = shared['value']
            log.append(('R', rid, val))
            if debug:
                print(f"[Reader {rid}] read {val}")
            time.sleep(random.random()*0.01)

            # salida sección lectora
            readcount_lock.acquire()
            readcount.value -= 1
            if readcount.value == 0:
                rw_mutex.release()
            readcount_lock.release()

    def writer(wid, ops):
        for _ in range(ops):
            rw_mutex.acquire()
            # sección crítica escritora
            shared['value'] += 1
            val = shared['value']
            log.append(('W', wid, val))
            if debug:
                print(f"[Writer {wid}] wrote {val}")
            time.sleep(random.random()*0.01)
            rw_mutex.release()

    procs = []
    for r in range(num_readers):
        procs.append(Process(target=reader, args=(r, ops_per_process)))
    for w in range(num_writers):
        procs.append(Process(target=writer, args=(w, ops_per_process)))

    for p in procs:
        p.start()
    for p in procs:
        p.join(timeout=join_timeout)

    for p in procs:
        if p.is_alive():
            try:
                p.terminate()
            except Exception:
                pass
            p.join(timeout=1)

    return list(log)

if __name__ == "__main__":
    # Código para ejecutar el módulo como script independiente (opcional)
    resultado = run_readers_writers(3, 2, 5, debug=True)
    print("Registro de operaciones:")
    for operacion in resultado:
        print(operacion)
