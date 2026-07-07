"""
CDC ActionZone V3 — Auto-update Launcher
ตรวจ GitHub ทุก 5 นาที ถ้ามีโค้ดใหม่ → git pull → restart Flask อัตโนมัติ
"""
import subprocess, sys, os, time, threading

DIR     = os.path.dirname(os.path.abspath(__file__))
SCRIPT  = os.path.join(DIR, "cdc_web.py")
CHECK_INTERVAL = 5 * 60  # วินาที (5 นาที)

_proc = None

def git(*args):
    r = subprocess.run(["git", "-C", DIR] + list(args),
                       capture_output=True, text=True)
    return r.returncode, r.stdout.strip(), r.stderr.strip()

def has_updates():
    """คืนค่า True ถ้ามี commit ใหม่บน origin"""
    git("fetch", "--quiet")
    code, out, _ = git("rev-list", "HEAD..origin/HEAD", "--count")
    return code == 0 and out.strip() != "0"

def pull():
    code, out, err = git("pull", "--quiet")
    if code == 0:
        print(f"  [launcher] ✓ git pull สำเร็จ")
    else:
        print(f"  [launcher] ✗ git pull failed: {err}")
    return code == 0

def start_flask():
    global _proc
    print(f"  [launcher] 🚀 Starting Flask...")
    _proc = subprocess.Popen([sys.executable, SCRIPT])

def restart_flask():
    global _proc
    print(f"  [launcher] 🔄 Restarting Flask (มีโค้ดใหม่)...")
    if _proc and _proc.poll() is None:
        _proc.terminate()
        try: _proc.wait(timeout=10)
        except: _proc.kill()
    time.sleep(1)
    start_flask()

def watcher():
    """รันใน background thread — check ทุก CHECK_INTERVAL วินาที"""
    time.sleep(30)  # รอให้ Flask start ก่อน
    while True:
        try:
            if has_updates():
                print(f"\n  [launcher] 📦 พบโค้ดใหม่บน GitHub!")
                if pull():
                    restart_flask()
            else:
                print(f"  [launcher] ✓ โค้ดอัปเดตแล้ว ({time.strftime('%H:%M')})")
        except Exception as e:
            print(f"  [launcher] ⚠ watcher error: {e}")
        time.sleep(CHECK_INTERVAL)

if __name__ == "__main__":
    print("\n  CDC ActionZone V3 — Auto-update Launcher")
    print(f"  Check GitHub ทุก {CHECK_INTERVAL//60} นาที")
    print("  กด Ctrl+C เพื่อหยุด\n")

    # Pull ล่าสุดก่อน start
    code, _, _ = git("rev-parse", "--is-inside-work-tree")
    is_git = (code == 0)
    if is_git:
        print("  [launcher] Pulling latest code...")
        pull()

    # Start Flask
    start_flask()

    # Start watcher thread (เฉพาะถ้าเป็น git repo)
    if is_git:
        t = threading.Thread(target=watcher, daemon=True)
        t.start()

    # รอให้ Flask ทำงาน (ถ้า crash ก็ restart)
    try:
        while True:
            _proc.wait()
            print("  [launcher] Flask หยุดทำงาน กำลัง restart...")
            time.sleep(3)
            start_flask()
    except KeyboardInterrupt:
        print("\n  [launcher] หยุดแล้ว")
        if _proc: _proc.terminate()
