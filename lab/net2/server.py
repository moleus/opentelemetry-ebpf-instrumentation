import socket
import struct
import sys
import threading


def read(c, n):
    while n:
        d = c.recv(min(n, 65536))
        if not d:
            raise OSError("closed")
        n -= len(d)


def serve(c):
    try:
        head = c.recv(16, socket.MSG_WAITALL)
        up, down = struct.unpack("!QQ", head)
        read(c, up)
        b = b"y" * 65536
        while down:
            k = min(down, len(b))
            c.sendall(b[:k])
            down -= k
        c.recv(1)
    finally:
        c.close()


s = socket.create_server(("0.0.0.0", int(sys.argv[1])))
while True:
    conn, _ = s.accept()
    threading.Thread(target=serve, args=(conn,)).start()
