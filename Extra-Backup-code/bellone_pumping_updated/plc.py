import os
import socket
import time
from typing import Any, Optional
import gvl
from plc_ads import PYADS_AVAILABLE, PYADS_IMPORT_ERROR, pyads

plc_in: Any = ''
plc_out: Any = ''


def get_plc_ip(net_id: str) -> Optional[str]:
    """Return configured PLC IP address for an AMS Net ID (for cloud/VPN ADS routing)."""
    plc_cfg = gvl.config.get("plc") or {}
    routes = plc_cfg.get("routes") or {}
    raw_ip = routes.get(net_id) or plc_cfg.get("default_ip") or ""
    ip_str = str(raw_ip).strip()
    return ip_str or None


def create_connection(net_id: str, port: Optional[int] = None) -> Any:
    """Create a pyads Connection using configured cloud/VPN IP routing when available."""
    target_port = gvl.controller_port if port is None else port
    plc_ip = get_plc_ip(net_id)
    if plc_ip:
        return pyads.Connection(net_id, target_port, ip_address=plc_ip)
    return pyads.Connection(net_id, target_port)


def configure_cloud_ads_routes() -> None:
    """Register Linux/cloud ADS local Net ID and PLC routes when configured."""
    if os.environ.get("BELLONE_MOCK_PLC") == "1" or not PYADS_AVAILABLE:
        return

    plc_cfg = gvl.config.get("plc") or {}
    sender_net_id = str(plc_cfg.get("sender_ams_net_id") or "").strip()
    if sender_net_id:
        try:
            if hasattr(pyads, "open_port"):
                pyads.open_port()
            if hasattr(pyads, "set_local_address"):
                pyads.set_local_address(sender_net_id)
                print(f"✅ Configured local ADS Net ID: {sender_net_id}")
        except Exception as exc:
            print(f"⚠️ Could not set local ADS Net ID {sender_net_id}: {exc}")

    routes = plc_cfg.get("routes") or {}
    route_user = str(plc_cfg.get("route_username") or "Administrator")
    route_pass = str(plc_cfg.get("route_password") or "")
    if not (sender_net_id and hasattr(pyads, "add_route_to_plc")):
        return

    hostname = socket.gethostname()
    for net_id, raw_ip in routes.items():
        plc_ip = str(raw_ip or "").strip()
        if not plc_ip:
            continue
        try:
            pyads.add_route_to_plc(
                sender_net_id,
                hostname,
                plc_ip,
                route_user,
                route_pass,
                route_name=f"bellone-{net_id}",
            )
            print(f"✅ Added ADS route for {net_id} -> {plc_ip}")
        except Exception as exc:
            print(f"⚠️ Failed adding ADS route for {net_id} ({plc_ip}): {exc}")


def check_controller_availability():
    """Verify all configured Bellone PLC controllers are reachable and available."""
    global plc_in, plc_out

    if os.environ.get("BELLONE_SKIP_STARTUP_PLC_CHECK") == "1":
        print("⚠️ BELLONE_SKIP_STARTUP_PLC_CHECK=1 set; skipping startup PLC availability gate.")
        return

    if not PYADS_AVAILABLE and os.environ.get("BELLONE_MOCK_PLC") != "1":
        raise RuntimeError(
            "Beckhoff TwinCAT ADS ('TcAdsDll.dll' / 'adslib') is not available on this machine "
            f"(original error: {PYADS_IMPORT_ERROR}). Install TwinCAT ADS for live PLC access, "
            "or set BELLONE_MOCK_PLC=1 to simulate PLC reads."
        )

    is_controller_available = False
    while not is_controller_available:
        all_available = True
        for controller in gvl.parameter_list[0]["controllers"]:
            net_id = controller["controller_net_id"]
            print(
                f"Trying to connect to bellona electric panel room controller "
                f"({controller['controller_name']}) on {net_id}, port:{gvl.controller_port}"
            )
            conn_in = None
            try:
                conn_in = create_connection(net_id, gvl.controller_port)
                conn_in.open()
                available = conn_in.read_by_name('GVL.controller_available', pyads.PLCTYPE_BOOL)
                print(f"Controller {net_id} available: {available}")
                if not available:
                    all_available = False
                    break
            except Exception as e:
                print(f"...unable to connect to controller {net_id}: {e}")
                all_available = False
                break
            finally:
                if conn_in is not None:
                    try:
                        conn_in.close()
                    except Exception:
                        pass

        if all_available:
            is_controller_available = True
        else:
            time.sleep(10)


def setLightingAuto(x):
    plc_out.write_by_name('GVL.lightingOctopusAuto', x, pyads.PLCTYPE_BOOL)


def startLightGroup(num):
    plc_out.write_by_name('GVL.light_group_' + str(num) + '_command', False, pyads.PLCTYPE_BOOL)
    print("starting Light group " + str(num))


def stopLightGroup(num):
    plc_out.write_by_name('GVL.light_group_' + str(num) + '_command', True, pyads.PLCTYPE_BOOL)
    print("stopping Light Group " + str(num))
