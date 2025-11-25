import json
from multiprocessing import freeze_support
import gradio as gr
from modules import run_producer_consumer, run_readers_writers, run_unietaxi

def run_pc_ui(buf_size, producers, consumers, items, join_timeout):
	res = run_producer_consumer(maxsize=int(buf_size), num_producers=int(producers),
	                            num_consumers=int(consumers), items_per_producer=int(items),
	                            join_timeout=float(join_timeout))
	return f"Total consumidos: {len(res)}\nMuestras: {json.dumps(res[:10], ensure_ascii=False)}"

def run_rw_ui(readers, writers, ops, join_timeout):
	log = run_readers_writers(num_readers=int(readers), num_writers=int(writers),
	                          ops_per_process=int(ops), join_timeout=float(join_timeout))
	writes = [e for e in log if e[0] == 'W']
	return f"Operaciones totales: {len(log)} (writes: {len(writes)})\nMuestras: {json.dumps(log[:10], ensure_ascii=False)}"

def run_unietaxi_ui(grid_size, clients, taxis, reqs_per_client, buf_size, join_timeout):
	trips = run_unietaxi(grid_size=int(grid_size), num_clients=int(clients), num_taxis=int(taxis),
	                     requests_per_client=int(reqs_per_client), buf_size=int(buf_size),
	                     join_timeout=float(join_timeout))
	total = len(trips)
	sample = trips[:10]
	return f"Viajes completados: {total}\nMuestras: {json.dumps(sample, ensure_ascii=False)}"

def build_gradio():
	with gr.Blocks() as demo:
		gr.Markdown("# Demo: Sincronización y Comunicación entre Procesos")

		with gr.Tab("Producer-Consumer"):
			with gr.Row():
				with gr.Column(scale=1):
					buf = gr.Number(value=5, label="Buffer size")
					prod = gr.Number(value=2, label="Producers")
					cons = gr.Number(value=2, label="Consumers")
					items = gr.Number(value=10, label="Items/prod")
					timeout_pc = gr.Number(value=5, label="Join timeout (s)")
					btn = gr.Button("Run PC")
				out_pc = gr.Textbox(label="Resultado PC", lines=8)
			btn.click(run_pc_ui, inputs=[buf, prod, cons, items, timeout_pc], outputs=out_pc)

		with gr.Tab("Readers-Writers"):
			with gr.Row():
				with gr.Column(scale=1):
					rd = gr.Number(value=3, label="Readers")
					wr = gr.Number(value=2, label="Writers")
					ops = gr.Number(value=5, label="Ops/process")
					timeout_rw = gr.Number(value=5, label="Join timeout (s)")
					btn_rw = gr.Button("Run RW")
				out_rw = gr.Textbox(label="Resultado RW", lines=8)
			btn_rw.click(run_rw_ui, inputs=[rd, wr, ops, timeout_rw], outputs=out_rw)

		with gr.Tab("UNIETAXI"):
			with gr.Row():
				with gr.Column(scale=1):
					grid = gr.Number(value=50, label="Grid size")
					clients = gr.Number(value=8, label="Clients")
					taxis = gr.Number(value=3, label="Taxis")
					reqs = gr.Number(value=4, label="Requests/client")
					buf_size = gr.Number(value=10, label="Queue buffer size")
					timeout_tx = gr.Number(value=5, label="Join timeout (s)")
					btn_tx = gr.Button("Run UNIETAXI")
				out_tx = gr.Textbox(label="Resultado UNIETAXI", lines=8)
			btn_tx.click(run_unietaxi_ui, inputs=[grid, clients, taxis, reqs, buf_size, timeout_tx], outputs=out_tx)

		gr.Markdown("Uso: ajuste parámetros y presione Run. Las operaciones usan multiprocessing y se sincronizan con semáforos/locks.")
	return demo

if __name__ == "__main__":
	# Protección necesaria en Windows para multiprocessing
	freeze_support()
	app = build_gradio()
	app.launch()
