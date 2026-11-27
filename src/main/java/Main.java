import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.ServerSocket;
import java.net.Socket;

public class Main {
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

        // RESP array format for ["ECHO", "hey"]:
        // parts[0] = "*2"
        // parts[1] = "$4"
        // parts[2] = "ECHO"
        // parts[3] = "$3"
        // parts[4] = "hey"
        if (parts.length >= 3) {
          String command = parts[2].toUpperCase();

          if (command.equals("PING")) {
            outputStream.write("+PONG\r\n".getBytes());
          } else if (command.equals("ECHO") && parts.length >= 5) {
            String arg = parts[4];
            String response = "$" + arg.length() + "\r\n" + arg + "\r\n";
            outputStream.write(response.getBytes());
          }
          outputStream.flush();
        }
      }
    } catch (IOException e) {
      System.out.println("IOException: " + e.getMessage());
    }
   
  }
}