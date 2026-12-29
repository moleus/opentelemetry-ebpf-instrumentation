import java.io.File;
import java.net.InetSocketAddress;
import com.sun.net.httpserver.HttpServer;

// Listens on the first port. Opens the second one when the file named last appears.
public class Lab {
    public static void main(String[] args) throws Exception {
        serve(Integer.parseInt(args[0]));
        if (args.length > 3) {
            while (!new File(args[3]).exists()) {
                Thread.sleep(200);
            }
            serve(Integer.parseInt(args[2]));
        }
        Thread.currentThread().join();
    }

    static void serve(int port) throws Exception {
        HttpServer server = HttpServer.create(new InetSocketAddress(port), 0);
        server.createContext("/", exchange -> {
            exchange.sendResponseHeaders(200, -1);
            exchange.close();
        });
        server.start();
    }
}
