# Informe técnico - Sincronización y Comunicación entre Procesos

1. Descripción del problema
- Objetivo y escenario abordado.

2. Primitivas utilizadas
- Lock, Semaphore, Manager, Value.
- Explicación breve de su rol.

3. Recursos críticos identificados
- Buffer acotado (productor-consumidor).
- Recurso compartido (lectores-escritores).

4. Secciones críticas y control
- Descripción de la sección crítica en cada módulo y cómo se protege.

5. Módulos y contratos (entradas/salidas)
- modules/producer_consumer.py:
  - Entradas: maxsize, num_producers, num_consumers, items_per_producer
  - Salidas: lista de tuplas (consumer_id, item) consumidos
- modules/reader_writer.py:
  - Entradas: num_readers, num_writers, ops_per_process
  - Salidas: registro de operaciones

6. Casos de prueba
- Escenarios normales y extremos (buffer=1, muchos productores, prioridad de escritores, etc.)

7. Resultados y análisis
- Registrar aquí salidas y observaciones.

