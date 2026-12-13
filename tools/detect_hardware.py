#!/usr/bin/env python3
"""
detect_hardware.py - print what this machine reports, to help you fill in docs/HARDWARE_SPEC.md

Best-effort and standard-library only.  The numbers are AUTO-DETECTED hints: check them
against your real machine (Task Manager / `lscpu` / `free -h`) before you submit.
"""
import json
import os
import platform
import subprocess
import sys


def _cpu_model():
    try:
        if sys.platform.startswith("linux"):
            with open("/proc/cpuinfo") as fh:
                for line in fh:
                    if line.lower().startswith("model name"):
                        return line.split(":", 1)[1].strip()
        if sys.platform == "darwin":
            return subprocess.check_output(["sysctl", "-n", "machdep.cpu.brand_string"], text=True).strip()
        if sys.platform.startswith("win"):
            out = subprocess.check_output(["wmic", "cpu", "get", "name"], text=True,
                                          stderr=subprocess.DEVNULL)
            lines = [x.strip() for x in out.splitlines() if x.strip() and x.strip().lower() != "name"]
            if lines:
                return lines[0]
    except Exception:           # noqa: BLE001
        pass
    return platform.processor() or "unknown"


def _ram_gib():
    try:
        if sys.platform.startswith("linux"):
            with open("/proc/meminfo") as fh:
                for line in fh:
                    if line.startswith("MemTotal"):
                        return round(int(line.split()[1]) / 1024 / 1024, 1)
        if sys.platform == "darwin":
            return round(int(subprocess.check_output(["sysctl", "-n", "hw.memsize"], text=True)) / 2 ** 30, 1)
        if sys.platform.startswith("win"):
            import ctypes

            class MEMSTAT(ctypes.Structure):
                _fields_ = [("dwLength", ctypes.c_ulong), ("dwMemoryLoad", ctypes.c_ulong),
                            ("ullTotalPhys", ctypes.c_ulonglong), ("ullAvailPhys", ctypes.c_ulonglong),
                            ("ullTotalPageFile", ctypes.c_ulonglong), ("ullAvailPageFile", ctypes.c_ulonglong),
                            ("ullTotalVirtual", ctypes.c_ulonglong), ("ullAvailVirtual", ctypes.c_ulonglong),
                            ("ullAvailExtendedVirtual", ctypes.c_ulonglong)]
            st = MEMSTAT()
            st.dwLength = ctypes.sizeof(MEMSTAT)
            ctypes.windll.kernel32.GlobalMemoryStatusEx(ctypes.byref(st))
            return round(st.ullTotalPhys / 2 ** 30, 1)
    except Exception:           # noqa: BLE001
        pass
    return None


def collect():
    return {
        "cpu_model_autodetected": _cpu_model(),
        "logical_cpus_autodetected": os.cpu_count(),
        "ram_gib_autodetected": _ram_gib(),
        "os_autodetected": "%s %s" % (platform.system(), platform.release()),
        "python_autodetected": platform.python_version(),
        "python_implementation": platform.python_implementation(),
    }


if __name__ == "__main__":
    info = collect()
    print(json.dumps(info, indent=2))
    print("\nCopy/verify these into docs/HARDWARE_SPEC.md (the file you fill in by hand).")
