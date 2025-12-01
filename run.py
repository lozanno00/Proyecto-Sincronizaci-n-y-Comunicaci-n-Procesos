from multiprocessing import freeze_support
from flask import Flask, request, jsonify, render_template_string
import json
from modules import (
    run_producer_consumer,
    run_readers_writers,
    run_unietaxi,
    start_simulation,
    pause_simulation,
    resume_simulation,
    stop_simulation,
    get_simulation_state
)

app = Flask(__name__)

# Nueva plantilla completa con SECCIÓN CENTRAL (estadísticas), SECCIÓN DERECHA (log) y panel inferior con pestañas
INDEX_HTML = """
<!doctype html>
<html>
<head>
  <meta charset="utf-8">
  <title>UNIETAXI Live Dashboard</title>
  <meta name="viewport" content="width=device-width,initial-scale=1">
  <link href="https://fonts.googleapis.com/css2?family=Inter:wght@300;400;600;700&display=swap" rel="stylesheet">
  <style>
    :root{
      --bg1:#071225; --card:linear-gradient(180deg,#0f172a,#071029); --accent:#7c3aed; --muted:#9fb3d6;
      --ok:#10b981; --warn:#f59e0b; --busy:#ef4444; --info:#60a5fa;
    }
    *{box-sizing:border-box}
    body{margin:0;font-family:Inter,system-ui,Segoe UI,Roboto,Arial;background:linear-gradient(180deg,var(--bg1),#05203a);color:#eaf2ff;padding:18px}
    .wrap{max-width:1400px;margin:0 auto}
    header{display:flex;align-items:center;justify-content:space-between;gap:12px;margin-bottom:14px}
    .brand{display:flex;gap:12px;align-items:center}
    .logo{font-size:20px;padding:10px 14px;border-radius:10px;background:linear-gradient(90deg,#ff9f00,#ff4d6d)}
    h1{margin:0;font-size:18px}
    .controls{display:flex;gap:8px}
    button{padding:8px 12px;border-radius:10px;border:0;cursor:pointer;background:#14203a;color:white}
    button.primary{background:linear-gradient(90deg,var(--accent),#06b6d4);font-weight:700}
    .topgrid{display:grid;grid-template-columns:40% 30% 30%;gap:14px}
    .card{background:var(--card);padding:14px;border-radius:12px;box-shadow:0 8px 30px rgba(2,6,23,0.6);border:1px solid rgba(255,255,255,0.03)}
    #map{width:100%;border-radius:10px;background:linear-gradient(180deg,#0c1220,#07203a);display:block}
    .legend{display:flex;gap:8px;flex-wrap:wrap;margin-top:8px}
    .dot{width:12px;height:12px;border-radius:50%;display:inline-block}
    .stats-grid{display:grid;grid-template-columns:repeat(2,1fr);gap:8px;margin-top:8px}
    .stat-card{background:rgba(255,255,255,0.03);padding:10px;border-radius:10px;display:flex;flex-direction:column;gap:6px}
    .stat-big{font-size:20px;font-weight:700}
    .small{font-size:12px;color:var(--muted)}
    .log-list{height:300px;overflow:auto;padding:8px;background:rgba(255,255,255,0.02);border-radius:8px}
    .log-item{padding:6px 8px;border-radius:6px;margin-bottom:6px}
    .log-icon{display:inline-block;width:22px}
    .tabs{margin-top:12px}
    .tab-buttons{display:flex;gap:8px;margin-bottom:8px}
    .tab-buttons button{flex:1}
    table{width:100%;border-collapse:collapse;font-size:13px}
    th,td{padding:6px 8px;border-bottom:1px solid rgba(255,255,255,0.03)}
    .green{background:rgba(16,185,129,0.08);color:#d8ffe8}
    .yellow{background:rgba(245,158,11,0.06);color:#fff7e6}
    @media(max-width:1100px){.topgrid{grid-template-columns:1fr} .topgrid > div{width:100%}}
  </style>
</head>
<body>
  <div class="wrap">
    <header>
      <div class="brand">
        <div class="logo">🚕 UNIETAXI</div>
        <div>
          <h1>UNIETAXI — Dashboard</h1>
          <div id="clock" style="font-size:12px;color:var(--muted)">Hora: --:--:--</div>
        </div>
      </div>
      <div class="controls">
        <button class="primary" onclick="startSim()">Iniciar Simulación</button>
        <button onclick="pauseSim()">Pausar</button>
        <button onclick="stopSim()">Detener</button>
        <button onclick="restartSim()">Reiniciar</button>
      </div>
    </header>

    <div class="topgrid">
      <!-- SECCIÓN IZQUIERDA: mapa -->
      <div class="card">
        <h3>Mapa (Grid)</h3>
        <div style="display:flex;gap:10px">
          <div style="flex:1">
            <canvas id="map" width="600" height="600"></canvas>
          </div>
          <div style="width:160px">
            <div class="legend">
              <div><span class="dot" style="background:var(--ok)"></span> Disponible</div>
              <div><span class="dot" style="background:var(--warn)"></span> En camino</div>
              <div><span class="dot" style="background:var(--busy)"></span> Ocupado</div>
              <div><span class="dot" style="background:var(--info)"></span> Cliente</div>
            </div>
            <div style="margin-top:12px">
              <label>Grid size <input id="grid" type="number" value="50" style="width:100%"></label>
              <label>Clients <input id="clients" type="number" value="6" style="width:100%"></label>
              <label>Taxis <input id="taxis" type="number" value="3" style="width:100%"></label>
            </div>
          </div>
        </div>
      </div>

      <!-- SECCIÓN CENTRAL: estadísticas -->
      <div class="card">
        <h3>Estadísticas en tiempo real</h3>
        <div class="stats-grid" id="statsGrid">
          <div class="stat-card">
            <div class="small">📊 Servicios activos ahora</div>
            <div class="stat-big" id="stat_active">0</div>
          </div>
          <div class="stat-card">
            <div class="small">✅ Servicios completados hoy</div>
            <div class="stat-big" id="stat_completed">0</div>
          </div>
          <div class="stat-card">
            <div class="small">🚖 Taxis disponibles / Total</div>
            <div class="stat-big" id="stat_taxis">0 / 0</div>
          </div>
          <div class="stat-card">
            <div class="small">👥 Clientes esperando</div>
            <div class="stat-big" id="stat_clients_wait">0</div>
          </div>
          <div class="stat-card">
            <div class="small">💰 Ganancia del día</div>
            <div class="stat-big" id="stat_earnings">$0.00</div>
          </div>
          <div class="stat-card">
            <div class="small">⭐ Calificación promedio</div>
            <div class="stat-big" id="stat_rating">0.0</div>
          </div>
        </div>

        <h4 style="margin-top:12px">Servicios por hora</h4>
        <canvas id="barChart" width="300" height="120" style="background:rgba(255,255,255,0.02);border-radius:8px"></canvas>

        <div style="margin-top:8px">
          <div class="small">Próximo cierre contable a las 12:00 PM</div>
          <div style="height:8px;background:rgba(255,255,255,0.03);border-radius:8px;margin-top:6px">
            <div id="progressBar" style="width:40%;height:8px;background:linear-gradient(90deg,#06b6d4,#7c3aed);border-radius:8px"></div>
          </div>
        </div>
      </div>

      <!-- SECCIÓN DERECHA: log -->
      <div class="card">
        <h3>Log de actividad (últimos 50)</h3>
        <div class="log-list" id="logList"></div>
      </div>
    </div>

    <!-- PANEL INFERIOR: PESTAÑAS -->
    <div class="card tabs" style="margin-top:12px">
      <div class="tab-buttons">
        <button onclick="showTab('taxis')">Taxis Activos</button>
        <button onclick="showTab('clients')">Clientes</button>
        <button onclick="showTab('tracking')">Seguimiento Diario</button>
        <button onclick="showTab('affiliations')">Afiliaciones Pendientes</button>
        <button onclick="showTab('reports')">Reportes al Gerente</button>
      </div>

      <div id="tab_taxis" class="tab" style="display:none">
        <h4>Taxis Activos</h4>
        <table id="tbl_taxis"><thead><tr><th>ID</th><th>Estado</th><th>Ubicación</th><th>Calif.</th><th>Viajes</th><th>Ganancia</th></tr></thead><tbody></tbody></table>
      </div>

      <div id="tab_clients" class="tab" style="display:none">
        <h4>Clientes</h4>
        <table id="tbl_clients"><thead><tr><th>ID</th><th>Estado</th><th>Ubicación</th><th>Destino</th><th>Taxi Asignado</th></tr></thead><tbody></tbody></table>
      </div>

      <div id="tab_tracking" class="tab" style="display:none">
        <h4>Seguimiento Diario (Top 5)</h4>
        <table id="tbl_tracking"><thead><tr><th>Cliente</th><th>Taxi</th><th>Origen→Destino</th><th>Estado</th><th>Tiempo</th></tr></thead><tbody></tbody></table>
      </div>

      <div id="tab_affiliations" class="tab" style="display:none">
        <h4>Afiliaciones Pendientes</h4>
        <div id="affList"></div>
      </div>

      <div id="tab_reports" class="tab" style="display:none">
        <h4>Reportes al Gerente</h4>
        <pre id="reportsOut">Cargando...</pre>
      </div>
    </div>
  </div>

<script>
/* clock */
function updateClock(){ document.getElementById('clock').textContent = 'Hora: ' + new Date().toLocaleTimeString(); }
setInterval(updateClock,1000); updateClock();

/* canvas map */
const map = document.getElementById('map');
const ctx = map.getContext('2d');
const W = map.width, H = map.height;
function drawGrid(){
  ctx.clearRect(0,0,W,H);
  ctx.fillStyle = '#071224'; ctx.fillRect(0,0,W,H);
  const cols = Number(document.getElementById('grid').value||50); const cell=W/cols;
  ctx.strokeStyle='rgba(255,255,255,0.03)';
  for(let i=0;i<=cols;i++){ ctx.beginPath(); ctx.moveTo(i*cell,0); ctx.lineTo(i*cell,H); ctx.stroke(); }
  for(let j=0;j<=cols;j++){ ctx.beginPath(); ctx.moveTo(0,j*cell); ctx.lineTo(W,j*cell); ctx.stroke(); }
}
function drawDot(x,y,color,label){ const cols=Number(document.getElementById('grid').value||50); const cell=W/cols; const cx=x*cell+cell/2, cy=y*cell+cell/2; ctx.beginPath(); ctx.fillStyle=color; ctx.shadowColor=color; ctx.shadowBlur=8; ctx.arc(cx,cy,Math.max(6,cell*0.28),0,Math.PI*2); ctx.fill(); ctx.shadowBlur=0; if(label){ ctx.font='12px Inter'; ctx.fillStyle='#001022'; ctx.fillText(label,cx+8,cy-8);} }

/* bar chart for services_by_hour */
const barC = document.getElementById('barChart'); const bctx = barC.getContext('2d');
function drawBar(data){
  bctx.clearRect(0,0,barC.width,barC.height);
  const pad=8; const w = barC.width - pad*2; const h = barC.height - pad*2;
  const max = Math.max(1, ...data.map(d=>d.count));
  const bw = w / data.length;
  data.forEach((d,i)=>{
    const hh = (d.count/max)*h;
    bctx.fillStyle = 'rgba(124,58,237,0.9)';
    bctx.fillRect(pad + i*bw, pad + (h-hh), bw*0.8, hh);
  });
}

/* polling and rendering */
let pollInterval = null;
function pollState(){
  fetch('/sim/state').then(r=>r.json()).then(s=>{
    if(!s.running){ document.getElementById('stat_active').textContent='0'; drawGrid(); return; }
    // map
    drawGrid();
    const taxis = s.taxis||[]; const clients = s.clients||[]; const reqs = s.requests||[];
    reqs.forEach(rq=>{
      // draw dashed pickup->drop lines
      const cols = Number(document.getElementById('grid').value||50); const cell=W/cols;
      const sx = rq.pickup[0]*cell + cell/2; const sy = rq.pickup[1]*cell + cell/2;
      const dx = rq.dropoff[0]*cell + cell/2; const dy = rq.dropoff[1]*cell + cell/2;
      ctx.setLineDash([6,6]); ctx.strokeStyle='rgba(255,255,255,0.06)'; ctx.beginPath(); ctx.moveTo(sx,sy); ctx.lineTo(dx,dy); ctx.stroke(); ctx.setLineDash([]);
    });
    clients.forEach(c=> drawDot(c.x, c.y, '#60a5fa', '📍'+c.client));
    taxis.forEach(t=>{
      let color='#10b981'; if(t.status==='to_pickup') color='#f59e0b'; if(t.status==='with_client') color='#ef4444';
      drawDot(t.x, t.y, color, '🚗'+t.taxi+' ⭐'+(t.rating||'4.0'));
    });

    // stats
    const stats = s.stats || {};
    document.getElementById('stat_active').textContent = stats.services_active || 0;
    document.getElementById('stat_completed').textContent = stats.services_completed_today || 0;
    document.getElementById('stat_taxis').textContent = (stats.taxis_available || 0) + ' / ' + (stats.total_taxis || 0);
    document.getElementById('stat_clients_wait').textContent = stats.clients_waiting || 0;
    document.getElementById('stat_earnings').textContent = '$' + (stats.total_earnings || 0).toFixed(2);
    document.getElementById('stat_rating').textContent = (stats.avg_rating || 0).toFixed(1);
    drawBar(stats.services_by_hour || []);

    // log
    const logs = s.events || [];
    const logList = document.getElementById('logList'); logList.innerHTML = '';
    logs.slice().reverse().forEach(ev=>{
      const el = document.createElement('div'); el.className='log-item';
      el.style.background = 'rgba(255,255,255,0.02)'; el.innerHTML = `<span class="log-icon">${ev.icon || ''}</span> [${ev.ts_str || ''}] ${ev.msg}`;
      logList.appendChild(el);
    });

    // bottom tables
    fillTaxisTable(taxis); fillClientsTable(clients, reqs); fillTracking(s);
    document.getElementById('tripsOut').textContent = JSON.stringify((s.completed||[]).slice(-10).reverse(), null, 2);
  }).catch(e=>{
    console.warn(e);
  });
}

function startPoll(){ if(pollInterval) clearInterval(pollInterval); pollInterval = setInterval(pollState, 600); pollState(); }
function stopPoll(){ if(pollInterval) clearInterval(pollInterval); pollInterval=null; }

function startSim(){
  const payload = { grid_size: Number(document.getElementById('grid').value), clients: Number(document.getElementById('clients').value), taxis: Number(document.getElementById('taxis').value), reqs_per_client: Number(document.getElementById('reqs').value) };
  fetch('/sim/start',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(payload)}).then(r=>r.json()).then(j=>{ startPoll(); });
}
function pauseSim(){ fetch('/sim/pause',{method:'POST'}).then(()=>{}); }
function stopSim(){ fetch('/sim/stop',{method:'POST'}).then(()=>{ stopPoll(); pollState(); }); }
function restartSim(){ stopSim(); setTimeout(()=>startSim(),600); }

/* bottom tab helpers */
function showTab(name){
  document.querySelectorAll('.tab').forEach(el=>el.style.display='none');
  document.getElementById('tab_'+name).style.display='block';
}
showTab('taxis');

function fillTaxisTable(taxis){
  const tbody = document.querySelector('#tbl_taxis tbody'); tbody.innerHTML='';
  taxis.forEach(t=>{
    const tr = document.createElement('tr');
    tr.className = (t.status==='available'?'green': t.status==='to_pickup'?'yellow':'');
    tr.innerHTML = `<td>${t.taxi}</td><td>${t.status}</td><td>${t.x},${t.y}</td><td>${t.rating||'-'}</td><td>${t.trips||0}</td><td>$${(t.earnings||0).toFixed(2)}</td>`;
    tbody.appendChild(tr);
  });
}
function fillClientsTable(clients, reqs){
  const tbody = document.querySelector('#tbl_clients tbody'); tbody.innerHTML='';
  clients.forEach(c=>{
    // find dest in reqs
    const req = reqs.find(r=>r.client===c.client);
    const dest = req? `${req.dropoff}` : '-';
    const assigned = (c.status==='waiting')? '-' : '-';
    const tr = document.createElement('tr');
    tr.innerHTML = `<td>${c.client}</td><td>${c.status}</td><td>${c.x},${c.y}</td><td>${dest}</td><td>${assigned}</td>`;
    tbody.appendChild(tr);
  });
}
function fillTracking(state){
  const tbody = document.querySelector('#tbl_tracking tbody'); tbody.innerHTML='';
  const active = (state.completed||[]).slice(-5).reverse();
  active.forEach(c=>{
    const tr = document.createElement('tr');
    tr.innerHTML = `<td>${c.client}</td><td>${c.taxi}</td><td>${c.pickup} → ${c.dropoff}</td><td>completed</td><td>-</td>`;
    tbody.appendChild(tr);
  });
}

/* init */
drawGrid(); pollState();
</script>
</body>
</html>
"""

@app.route("/", methods=["GET"])
def index():
    return render_template_string(INDEX_HTML)

@app.route("/run_pc", methods=["POST"])
def api_run_pc():
    try:
        body = request.get_json(force=True)
        res = run_producer_consumer(
            maxsize=int(body.get("buf_size", 5)),
            num_producers=int(body.get("producers", 2)),
            num_consumers=int(body.get("consumers", 2)),
            items_per_producer=int(body.get("items", 10)),
            join_timeout=float(body.get("join_timeout", 5))
        )
        return jsonify({"total_consumed": len(res), "sample": res[:20]})
    except Exception as e:
        return jsonify({"error": str(e)}), 500

@app.route("/run_rw", methods=["POST"])
def api_run_rw():
    try:
        body = request.get_json(force=True)
        log = run_readers_writers(
            num_readers=int(body.get("readers", 3)),
            num_writers=int(body.get("writers", 2)),
            ops_per_process=int(body.get("ops", 5)),
            join_timeout=float(body.get("join_timeout", 5))
        )
        writes = [e for e in log if e[0] == 'W']
        return jsonify({"total_ops": len(log), "writes": len(writes), "sample": log[:20]})
    except Exception as e:
        return jsonify({"error": str(e)}), 500

@app.route("/run_unietaxi", methods=["POST"])
def api_run_unietaxi():
    try:
        body = request.get_json(force=True)
        trips = run_unietaxi(
            grid_size=int(body.get("grid_size", 50)),
            num_clients=int(body.get("clients", 8)),
            num_taxis=int(body.get("taxis", 3)),
            requests_per_client=int(body.get("reqs_per_client", 4)),
            buf_size=int(body.get("buf_size", 10)),
            join_timeout=float(body.get("join_timeout", 5))
        )
        return jsonify({"completed_trips": len(trips), "sample": trips[:20]})
    except Exception as e:
        return jsonify({"error": str(e)}), 500

# Simulation control endpoints
@app.route("/sim/start", methods=["POST"])
def api_sim_start():
    try:
        body = request.get_json(force=True)
        grid = int(body.get("grid_size", 50))
        clients = int(body.get("clients", 6))
        taxis = int(body.get("taxis", 3))
        reqs = int(body.get("reqs_per_client", 4))
        ok = start_simulation(grid_size=grid, num_clients=clients, num_taxis=taxis, requests_per_client=reqs, debug=False)
        return jsonify({"started": bool(ok)})
    except Exception as e:
        return jsonify({"error": str(e)}), 500

@app.route("/sim/pause", methods=["POST"])
def api_sim_pause():
    try:
        ok = pause_simulation()
        return jsonify({"paused": bool(ok)})
    except Exception as e:
        return jsonify({"error": str(e)}), 500

@app.route("/sim/resume", methods=["POST"])
def api_sim_resume():
    try:
        ok = resume_simulation()
        return jsonify({"resumed": bool(ok)})
    except Exception as e:
        return jsonify({"error": str(e)}), 500

@app.route("/sim/stop", methods=["POST"])
def api_sim_stop():
    try:
        ok = stop_simulation()
        return jsonify({"stopped": bool(ok)})
    except Exception as e:
        return jsonify({"error": str(e)}), 500

@app.route("/sim/state", methods=["GET"])
def api_sim_state():
    try:
        state = get_simulation_state()
        return jsonify(state)
    except Exception as e:
        return jsonify({"error": str(e)}), 500

if __name__ == "__main__":
    # Protección necesaria en Windows para multiprocessing + servidor Flask
    freeze_support()
    # Desactivar reloader para evitar respawn de procesos en Windows
    app.run(host="127.0.0.1", port=7860, debug=False, use_reloader=False, threaded=True)
