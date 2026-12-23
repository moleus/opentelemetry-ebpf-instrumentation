import socket, threading
def serve(port):
    s = socket.create_server(("0.0.0.0", port))
    while True:
        c, _ = s.accept()
        threading.Thread(target=drain, args=(c,)).start()
def drain(c):
    while c.recv(65536):
        pass
    c.close()
for p in range(9000, 9005):
    threading.Thread(target=serve, args=(p,)).start()
