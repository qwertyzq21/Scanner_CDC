"""
CDC ActionZone V3 - Auto-restart Launcher
Watch cdc_web.py every 3s, restart Flask when file changes
"""
import subprocess, sys, os, time, threading

DIR    = os.path.dirname(os.path.abspath(__file__))
SCRIPT = os.path.join(DIR, "cdc_web.py")

_proc  = None
_mtime = None

def get_mtime():
    try: return os.path.getmtime(SCRIPT)
    except: return None

def start_flask():
    global _proc, _mtime
    _mtime = get_mtime()
    print("  [launcher] Starting Flask...")
    _proc = subprocess.Popen([sys.executable, SCRIPT])

def restart_flask():
    global _proc
    print("\n  [launcher] File changed - Restarting Flask...")
    if _proc and _proc.poll() is None:
        _proc.terminate()
        try: _proc.wait(timeout=8)
        except: _proc.kill()
    time.sleep(1)
    start_flask()

def watcher():
    while True:
        time.sleep(3)
        try:
            mt = get_mtime()
            if mt and mt != _mtime:
                restart_flask()
        except Exception as e:
            print("  [launcher] watcher error:", e)

if __name__ == "__main__":
    print("\n  CDC ActionZone V3 - Auto-restart Launcher")
    print("  Watching cdc_web.py - restarts automatically on change")
    print("  Press Ctrl+C to stop\n")

    start_flask()
    threading.Thread(target=watcher, daemon=True).start()

    try:
        while True:
            _proc.wait()
            if _proc.returncode != 0:
                print("  [launcher] Flask stopped, restarting...")
                time.sleep(3)
                start_flask()
    except KeyboardInterrupt:
        print("\n  [launcher] Stopped.")
        if _proc: _proc.terminate()
