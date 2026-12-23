import socket
import struct
import sys

host, port, up, down = sys.argv[1], int(sys.argv[2]), int(sys.argv[3]), int(sys.argv[4])
s = socket.create_connection((host, port), 10)
s.settimeout(60)
s.sendall(struct.pack("!QQ", up, down))
b = b"x" * 65536
while up:
    k = min(up, len(b))
    s.sendall(b[:k])
    up -= k
while down:
    d = s.recv(min(down, 65536))
    if not d:
        sys.exit("closed early")
    down -= len(d)
s.close()
