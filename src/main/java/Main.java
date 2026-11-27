import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

public class Main {
  // 1. Add this map to store key-value pairs across client threads
  private static final Map<String, String> store = new ConcurrentHashMap<>();

  public static void main(String[] args) {
    int port = 6379;
    try (ServerSocket serverSocket = new ServerSocket(port)) {
      serverSocket.setReuseAddress(true);

      // Continuously accept new client connections
      while (true) {
        Socket clientSocket = serverSocket.accept();
        new Thread(() -> handleClient(clientSocket)).start();
      }
    } catch (IOException e) {
      System.out.println("IOException: " + e.getMessage());
    }
  }

  private static void handleClient(Socket clientSocket) {
    try (clientSocket;
        InputStream inputStream = clientSocket.getInputStream();
        OutputStream outputStream = clientSocket.getOutputStream()) {

      byte[] buffer = new byte[1024];
      int bytesRead;

      while ((bytesRead = inputStream.read(buffer)) != -1) {
        String request = new String(buffer, 0, bytesRead);
        String[] parts = request.split("\r\n");

        if (parts.length >= 3) {
          String command = parts[2].toUpperCase();

          // 2. Replace your old if/else block with this updated one
          if (command.equals("PING")) {
            outputStream.write("+PONG\r\n".getBytes());
          } else if (command.equals("ECHO") && parts.length >= 5) {
            String arg = parts[4];
            String response = "$" + arg.length() + "\r\n" + arg + "\r\n";
            outputStream.write(response.getBytes());
          } else if (command.equals("SET") && parts.length >= 7) {
            String key = parts[4];
            String value = parts[6];
            store.put(key, value);
            outputStream.write("+OK\r\n".getBytes());
          } else if (command.equals("GET") && parts.length >= 5) {
            String key = parts[4];
            String value = store.get(key);
            if (value != null) {
              String response = "$" + value.length() + "\r\n" + value + "\r\n";
              outputStream.write(response.getBytes());
            } else {
              outputStream.write("$-1\r\n".getBytes());
            }
          }
          outputStream.flush();
        }
      }
    } catch (IOException e) {
      System.out.println("IOException: " + e.getMessage());
    }
  }
}