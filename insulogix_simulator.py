#!/usr/bin/env python3
"""
Simulador Modbus TCP - Insulogix G2 (Megger)
Escucha en 127.0.0.1:502, Unit ID: 2

Uso:
    sudo python3 insulogix_simulator.py
    sudo python3 insulogix_simulator.py --port 5020   # sin sudo

El archivo insulogix_values.json se recarga cada RELOAD_INTERVAL segundos.
Los campos con {"min": X, "max": Y} generan un valor aleatorio en cada ciclo.
"""

import argparse
import json
import logging
import random
import struct
import threading
import time
from pathlib import Path

from pymodbus.datastore import (
    ModbusSequentialDataBlock,
    ModbusServerContext,
    ModbusSlaveContext,
)
from pymodbus.server import StartTcpServer

# ---------------------------------------------------------------------------
# Configuración
# ---------------------------------------------------------------------------
CONFIG_FILE = Path(__file__).parent / "insulogix_values.json"
RELOAD_INTERVAL = 5      # segundos entre recargas del JSON
UNIT_ID = 0x02           # Unit ID del esclavo

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(levelname)-8s  %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
log = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def float_to_registers(value: float) -> list[int]:
    """Empaqueta un float32 en dos registros de 16 bits (big-endian, big word order)."""
    raw = struct.pack(">f", float(value))
    high = struct.unpack(">H", raw[0:2])[0]
    low  = struct.unpack(">H", raw[2:4])[0]
    return [high, low]


def resolve(field) -> float:
    """Si el campo tiene min/max retorna un random; si es escalar lo devuelve tal cual."""
    if isinstance(field, dict):
        return random.uniform(field["min"], field["max"])
    return float(field)


def load_config() -> dict:
    with open(CONFIG_FILE, encoding="utf-8") as f:
        return json.load(f)


# ---------------------------------------------------------------------------
# Mapa de registros
# ---------------------------------------------------------------------------

def build_holding_registers(config: dict) -> list[int]:
    """
    Construye el bloque de 96 holding registers a partir del JSON.

    Mapa (FC3, direcciones Modbus):
      0-1   C2H2                   (simulado)
      2-3   RoC_C2H2_hora
      4-5   RoC_C2H2_dia
      6-7   H2                     (simulado)
      8-9   RoC_H2_hora
      10-11 RoC_H2_dia
      12-13 Humedad_Relativa       (simulado)
      14-15 RoC_HR_hora
      16-17 RoC_HR_dia
      18-19 Humedad_ppm            (simulado)
      20-21 RoC_Humedad_ppm_hora
      22-23 RoC_Humedad_ppm_dia
      32-33 Temperatura_Celda_Gas
      34-35 Temperatura_Aceite
      42-43 Ganancia_C2H2
      44-45 Desviacion_C2H2
      46-47 Ganancia_H2
      48-49 Desviacion_H2
      50-51 Ganancia_HR
      52-53 Desviacion_HR
      62-63 Alerta_C2H2  (umbral)
      64-65 Alarma_C2H2  (umbral)
      66-67 RoC_Alarma_C2H2_hora
      68-69 RoC_Alarma_C2H2_dia
      70-71 Retardo_Alarma_C2H2
      72-73 Alerta_H2    (umbral)
      74-75 Alarma_H2    (umbral)
      76-77 RoC_Alarma_H2_hora
      78-79 RoC_Alarma_H2_dia
      80-81 Retardo_Alarma_H2
      82-83 Alerta_HR    (umbral)
      84-85 Alarma_HR    (umbral)
      90-91 Retardo_Alarma_Humedad
      92-93 Alerta_Humedad_ppm
      94-95 Alarma_Humedad_ppm
    """
    regs = [0] * 96
    ts   = config["timeseries"]
    att  = config["attributes"]

    def wr(addr: int, val):
        pair = float_to_registers(resolve(val))
        regs[addr]     = pair[0]
        regs[addr + 1] = pair[1]

    # Timeseries
    wr(0,  ts["C2H2"])
    wr(2,  ts["RoC_C2H2_hora"])
    wr(4,  ts["RoC_C2H2_dia"])
    wr(6,  ts["H2"])
    wr(8,  ts["RoC_H2_hora"])
    wr(10, ts["RoC_H2_dia"])
    wr(12, ts["Humedad_Relativa"])
    wr(14, ts["RoC_HR_hora"])
    wr(16, ts["RoC_HR_dia"])
    wr(18, ts["Humedad_ppm"])
    wr(20, ts["RoC_Humedad_ppm_hora"])
    wr(22, ts["RoC_Humedad_ppm_dia"])
    wr(32, ts["Temperatura_Celda_Gas"])
    wr(34, ts["Temperatura_Aceite"])

    # Attributes
    wr(42, att["Ganancia_C2H2"])
    wr(44, att["Desviacion_C2H2"])
    wr(46, att["Ganancia_H2"])
    wr(48, att["Desviacion_H2"])
    wr(50, att["Ganancia_HR"])
    wr(52, att["Desviacion_HR"])
    wr(62, att["Alerta_C2H2"])
    wr(64, att["Alarma_C2H2"])
    wr(66, att["RoC_Alarma_C2H2_hora"])
    wr(68, att["RoC_Alarma_C2H2_dia"])
    wr(70, att["Retardo_Alarma_C2H2"])
    wr(72, att["Alerta_H2"])
    wr(74, att["Alarma_H2"])
    wr(76, att["RoC_Alarma_H2_hora"])
    wr(78, att["RoC_Alarma_H2_dia"])
    wr(80, att["Retardo_Alarma_H2"])
    wr(82, att["Alerta_HR"])
    wr(84, att["Alarma_HR"])
    wr(90, att["Retardo_Alarma_Humedad"])
    wr(92, att["Alerta_Humedad_ppm"])
    wr(94, att["Alarma_Humedad_ppm"])

    return regs


def build_discrete_inputs(config: dict) -> list[int]:
    """
    Construye el bloque de 24 discrete inputs a partir del JSON.

    Mapa (FC2, direcciones Modbus):
      12  Alerta_Sistema
      13  Alarma_Sistema
      14  Alerta_C2H2
      15  Alarma_C2H2
      16  Alarma_RoC_C2H2
      17  Alerta_H2
      18  Alarma_H2
      19  Alarma_RoC_H2
      20  Alerta_HR
      21  Alarma_HR
      22  Alerta_Humedad_ppm
      23  Alarma_Humedad_ppm
    """
    di   = [0] * 24
    bits = config["discrete_inputs"]

    di[12] = int(bool(bits["Alerta_Sistema"]))
    di[13] = int(bool(bits["Alarma_Sistema"]))
    di[14] = int(bool(bits["Alerta_C2H2"]))
    di[15] = int(bool(bits["Alarma_C2H2"]))
    di[16] = int(bool(bits["Alarma_RoC_C2H2"]))
    di[17] = int(bool(bits["Alerta_H2"]))
    di[18] = int(bool(bits["Alarma_H2"]))
    di[19] = int(bool(bits["Alarma_RoC_H2"]))
    di[20] = int(bool(bits["Alerta_HR"]))
    di[21] = int(bool(bits["Alarma_HR"]))
    di[22] = int(bool(bits["Alerta_Humedad_ppm"]))
    di[23] = int(bool(bits["Alarma_Humedad_ppm"]))

    return di


# ---------------------------------------------------------------------------
# Hilo actualizador
# ---------------------------------------------------------------------------

def updater_loop(context: ModbusServerContext) -> None:
    """Lee el JSON y escribe los valores en el datastore cada RELOAD_INTERVAL segundos."""
    while True:
        try:
            config = load_config()

            # con single=True el contexto ES el slave directamente
            slave = context[0x00]

            hr = build_holding_registers(config)
            slave.setValues(3, 0, hr)

            di = build_discrete_inputs(config)
            slave.setValues(2, 0, di)

            log.info("Registros actualizados — C2H2=%.3f  H2=%.3f  HR=%.2f%%  Hum_ppm=%.2f",
                     *[struct.unpack(">f", struct.pack(">HH", hr[a], hr[a+1]))[0]
                       for a in (0, 6, 12, 18)])

        except FileNotFoundError:
            log.error("No se encontró %s", CONFIG_FILE)
        except (KeyError, ValueError, json.JSONDecodeError) as exc:
            log.error("Error en el JSON: %s", exc)
        except Exception as exc:
            log.error("Error inesperado: %s", exc)

        time.sleep(RELOAD_INTERVAL)


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def main() -> None:
    parser = argparse.ArgumentParser(description="Simulador Modbus TCP - Insulogix G2")
    parser.add_argument("--host", default="127.0.0.1", help="IP de escucha (default: 127.0.0.1)")
    parser.add_argument("--port", type=int, default=502, help="Puerto TCP (default: 502, requiere sudo)")
    args = parser.parse_args()

    # Datastore inicial con ceros
    store = ModbusSlaveContext(
        di=ModbusSequentialDataBlock(0, [0] * 24),   # FC2 discrete inputs
        co=ModbusSequentialDataBlock(0, [0] * 24),   # FC1 coils (no usados)
        hr=ModbusSequentialDataBlock(0, [0] * 96),   # FC3 holding registers
        ir=ModbusSequentialDataBlock(0, [0] * 96),   # FC4 input registers (no usados)
    )
    # single=True: acepta cualquier Unit ID entrante (más compatible con gateways)
    context = ModbusServerContext(slaves=store, single=True)

    # Lanzar hilo actualizador
    updater = threading.Thread(target=updater_loop, args=(context,), daemon=True)
    updater.start()

    log.info("Servidor Modbus TCP iniciado en %s:%d  Unit ID: %d", args.host, args.port, UNIT_ID)
    log.info("Recargando %s cada %d segundos", CONFIG_FILE.name, RELOAD_INTERVAL)

    StartTcpServer(context=context, address=(args.host, args.port))


if __name__ == "__main__":
    main()
