from contextlib import suppress
import os
import time
import gvl
from plc_ads import PYADS_AVAILABLE, PYADS_IMPORT_ERROR, pyads

for allcontroller in gvl.parameter_list[0]["controllers"]:
    print("##", allcontroller["controller_net_id"])

plc_in = ""
plc_out = ""
print("==>", gvl.parameter_list[0]["controllers"][0]["controller_net_id"])
print("-->", gvl.controller_port)


def check_controller_availability():
    """Verify all configured Lightbridge PLC controllers are reachable without leaking ADS handles."""
    if not PYADS_AVAILABLE and os.environ.get("LIGHTBRIDGE_MOCK_PLC") != "1" and not gvl.LOCAL_DEV_DRY_RUN:
        raise RuntimeError(
            "Beckhoff TwinCAT ADS ('TcAdsDll.dll') is not available on this machine "
            f"(original error: {PYADS_IMPORT_ERROR}). Install TwinCAT ADS for live PLC access, "
            "or set LIGHTBRIDGE_MOCK_PLC=1 to simulate PLC reads locally."
        )
    if gvl.LOCAL_DEV_DRY_RUN or os.environ.get("LIGHTBRIDGE_MOCK_PLC") == "1":
        print("⚠️ PLC check running in MOCK/DRY-RUN mode (no live TwinCAT ADS connection).")
    is_controller_available = False
    while not is_controller_available:
        print(
            f"Trying to connect to lightbridge Pumps controller on "
            f"{gvl.parameter_list[0]['controllers'][0]['controller_net_id']}, port:{gvl.controller_port}"
        )
        all_available = True
        try:
            for controller in gvl.parameter_list[0]["controllers"]:
                conn = None
                try:
                    conn = pyads.Connection(controller["controller_net_id"], gvl.controller_port)
                    conn.open()
                    available = bool(conn.read_by_name("GVL.controller_available", pyads.PLCTYPE_BOOL))
                    print(f"{controller['controller_net_id']} available={available}")
                    if not available:
                        all_available = False
                finally:
                    if conn is not None:
                        with suppress(Exception):
                            conn.close()

            is_controller_available = all_available
            if not is_controller_available:
                print("...controller reported unavailable, retrying in 10s")
                time.sleep(10)
        except Exception as exc:
            print(f"...unable to connect to controller: {exc}")
            is_controller_available = False
            time.sleep(10)


def setLightingAuto(x):
    plc_out.write_by_name("GVL.lightingOctopusAuto", x, pyads.PLCTYPE_BOOL)


def startLightGroup(num):
    plc_out.write_by_name("GVL.light_group_" + str(num) + "_command", False, pyads.PLCTYPE_BOOL)
    print("starting Light group " + str(num))


def stopLightGroup(num):
    plc_out.write_by_name("GVL.light_group_" + str(num) + "_command", True, pyads.PLCTYPE_BOOL)
    print("stopping Light Group " + str(num))
