# Crash demo for the viva.
# Run:  docker compose exec --index 2 worker python crash.py
# It kills worker.py with SIGKILL (like pulling the power).
# The unfinished batch was not acked, so rabbitmq gives it to another worker.
# restart: always then starts this container again.
import os
import signal

for pid in os.listdir("/proc"):
    # skip pid 1 (tini) and this script
    if not pid.isdigit() or pid == "1" or int(pid) == os.getpid():
        continue
    try:
        cmd = open("/proc/" + pid + "/cmdline", "rb").read()
    except OSError:
        continue
    if b"worker.py" in cmd:
        print("killing worker.py, pid", pid)
        os.kill(int(pid), signal.SIGKILL)
